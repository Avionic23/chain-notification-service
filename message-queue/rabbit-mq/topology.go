package rabbit_mq

// Topology: every exchange, queue and binding of the system, declared in one place.
//
//	exchange blocks (topic, AE=unroutable)
//	    "eip155.1"        ──▶ queue blocks.eip155.1       (one per chain)
//	exchange transfers (topic, AE=unroutable)
//	    "#"               ──▶ queue transfers             (all chains)
//	exchange dlx (direct)
//	    "blocks.eip155.1" ──▶ queue blocks.eip155.1.dlq
//	    "transfers"       ──▶ queue transfers.dlq
//	exchange unroutable (fanout)
//	                      ──▶ queue unroutable
//
// Every work queue dead-letters into dlx with its own name as routing key, so
// each has exactly one DLQ. Messages land there when a consumer rejects them
// (Nack without requeue) or after DeliveryLimit failed deliveries.
// Messages that match no binding go to the unroutable queue instead of being
// dropped. Nothing consumes the DLQs or the unroutable queue: they are parking
// lots to alert on, inspect and replay from.
//
// Declare is idempotent: every service calls it at startup (and after a
// reconnect), in any order. Publishers and consumers never declare anything
// themselves; they only use the names below.
//
// Queue and exchange arguments cannot be changed after creation. Changing one
// here makes Declare fail with 406 PRECONDITION_FAILED until the entity is
// deleted and re-created (locally: make mq-reset).

import (
	"errors"
	"fmt"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"

	"notification-service/internal/chain"
)

const (
	ExchangeBlocks     = "blocks"
	ExchangeTransfers  = "transfers"
	ExchangeDLX        = "dlx"
	ExchangeUnroutable = "unroutable"

	QueueTransfers  = "transfers"
	QueueUnroutable = "unroutable"
)

const (
	DefaultDeliveryLimit       = 10
	DefaultUnroutableMaxLength = 100_000
)

// RoutingKey converts a CAIP-2 chain id into its routing key: "eip155:1" → "eip155.1".
// Topic routing keys are dot-separated words; CAIP-2 never contains dots, so the
// conversion is reversible.
func RoutingKey(chainID string) string { return strings.Replace(chainID, ":", ".", 1) }

// BlocksQueue is the per-chain block work queue: "eip155:1" → "blocks.eip155.1".
func BlocksQueue(chainID string) string { return "blocks." + RoutingKey(chainID) }

// DLQ is the dead-letter queue of a work queue: "transfers" → "transfers.dlq".
func DLQ(queue string) string { return queue + ".dlq" }

type Topology struct {
	// CAIP-2 ids of the chains to create block queues for.
	Chains []string
	// Deliveries after which a message is dead-lettered instead of redelivered.
	// 0 = DefaultDeliveryLimit.
	DeliveryLimit int
	// Cap of the unroutable queue; the oldest messages are dropped beyond it.
	// 0 = DefaultUnroutableMaxLength.
	UnroutableMaxLength int
}

func (t Topology) Validate() error {
	seen := make(map[string]bool, len(t.Chains))
	for _, c := range t.Chains {
		if !chain.Valid(c) {
			return fmt.Errorf("topology: chain %q is not a CAIP-2 id", c)
		}
		if seen[c] {
			return fmt.Errorf("topology: chain %q listed twice", c)
		}
		seen[c] = true
	}
	if t.DeliveryLimit < 0 || t.UnroutableMaxLength < 0 {
		return errors.New("topology: limits must not be negative")
	}
	return nil
}

// Declare creates everything that is missing. Use a dedicated channel: a failed
// declaration closes the channel it was sent on.
func (t Topology) Declare(ch *amqp.Channel) error {
	if err := t.Validate(); err != nil {
		return err
	}
	deliveryLimit := t.DeliveryLimit
	if deliveryLimit == 0 {
		deliveryLimit = DefaultDeliveryLimit
	}
	unroutableMax := t.UnroutableMaxLength
	if unroutableMax == 0 {
		unroutableMax = DefaultUnroutableMaxLength
	}

	// 1. Safety nets first: they must exist before anything can be
	//    dead-lettered or misrouted into them, otherwise messages are dropped.
	if err := declareExchange(ch, ExchangeUnroutable, amqp.ExchangeFanout, nil); err != nil {
		return err
	}
	if err := declareQueue(ch, QueueUnroutable, amqp.Table{
		"x-max-length": int64(unroutableMax),
		"x-overflow":   "drop-head",
	}); err != nil {
		return err
	}
	if err := bind(ch, QueueUnroutable, "", ExchangeUnroutable); err != nil {
		return err
	}
	if err := declareExchange(ch, ExchangeDLX, amqp.ExchangeDirect, nil); err != nil {
		return err
	}

	// 2. Work exchanges. Unmatched messages go to the alternate exchange.
	for _, name := range []string{ExchangeBlocks, ExchangeTransfers} {
		if err := declareExchange(ch, name, amqp.ExchangeTopic, amqp.Table{
			"alternate-exchange": ExchangeUnroutable,
		}); err != nil {
			return err
		}
	}

	// 3. Work queues, each with its DLQ.
	for _, chain := range t.Chains {
		if err := declareWorkQueue(ch, BlocksQueue(chain), ExchangeBlocks, RoutingKey(chain), deliveryLimit); err != nil {
			return err
		}
	}
	return declareWorkQueue(ch, QueueTransfers, ExchangeTransfers, "#", deliveryLimit)
}

// declareWorkQueue declares queue, its DLQ and both bindings.
func declareWorkQueue(ch *amqp.Channel, queue, exchange, bindingKey string, deliveryLimit int) error {
	dlq := DLQ(queue)
	if err := declareQueue(ch, dlq, nil); err != nil { // no DLX of its own: never loops
		return err
	}
	if err := bind(ch, dlq, queue, ExchangeDLX); err != nil {
		return err
	}
	if err := declareQueue(ch, queue, amqp.Table{
		"x-dead-letter-exchange":    ExchangeDLX,
		"x-dead-letter-routing-key": queue,
		"x-delivery-limit":          int64(deliveryLimit),
		// Dead-letter at-least-once: a message leaves this queue only after the
		// DLQ has confirmed it. Requires reject-publish overflow.
		"x-dead-letter-strategy": "at-least-once",
		"x-overflow":             "reject-publish",
	}); err != nil {
		return err
	}
	return bind(ch, queue, bindingKey, exchange)
}

func declareExchange(ch *amqp.Channel, name, kind string, args amqp.Table) error {
	// durable, not auto-deleted, not internal, wait for the reply
	if err := ch.ExchangeDeclare(name, kind, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare exchange %q: %w", name, err)
	}
	return nil
}

// declareQueue declares a durable quorum queue (replicated, supports delivery limits).
func declareQueue(ch *amqp.Channel, name string, args amqp.Table) error {
	if args == nil {
		args = amqp.Table{}
	}
	args["x-queue-type"] = amqp.QueueTypeQuorum
	// durable, not auto-deleted, not exclusive, wait for the reply
	if _, err := ch.QueueDeclare(name, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare queue %q: %w", name, err)
	}
	return nil
}

func bind(ch *amqp.Channel, queue, key, exchange string) error {
	if err := ch.QueueBind(queue, key, exchange, false, nil); err != nil {
		return fmt.Errorf("bind queue %q to %q with key %q: %w", queue, exchange, key, err)
	}
	return nil
}
