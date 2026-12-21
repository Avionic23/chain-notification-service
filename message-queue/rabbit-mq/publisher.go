package rabbit_mq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"notification-service/internal/backoff"
	mq "notification-service/message-queue"
)

var (
	// ErrNotConfirmed: the broker nacked the message. Returned wrapped in
	// mq.ErrRejected. (A channel that closed before confirming is
	// mq.ErrUnavailable instead: the message may have been delivered.)
	ErrNotConfirmed = errors.New("rabbitmq: publish nacked by broker")
	ErrClosed       = errors.New("rabbitmq: publisher closed")
)

type PublisherOptions struct {
	// Retry covers short connection failures: a dropped connection or
	// channel, a broker restart. Each attempt reconnects first. Keep it short:
	// a broker that stays down is the caller's to handle (the scanner's next
	// tick, a handler's mq.Retry). Zero → defaultPublishPolicy.
	Retry backoff.Policy
}

// About 0.3s of waiting at most: 3 attempts, 100ms then 200ms (±50%).
var defaultPublishPolicy = backoff.Policy{Base: 100 * time.Millisecond, Max: time.Second, Attempts: 3, Jitter: 0.5}

func (o *PublisherOptions) setDefaults() {
	if o.Retry == (backoff.Policy{}) {
		o.Retry = defaultPublishPolicy
	}
}

var _ mq.Publisher = (*Publisher)(nil)

// Publisher publishes to one exchange with publisher confirms.
// Safe for concurrent use. It never declares anything itself: the exchange
// comes from Config.Topology (or was declared by another service).
//
// Publish retries short connection failures itself (Options.Retry),
// reconnecting before each attempt. What it can't fix comes back classified:
// mq.ErrUnavailable, mq.ErrRejected or mq.ErrMisconfigured.
type Publisher struct {
	cfg      Config
	exchange string
	opts     PublisherOptions

	mu     sync.Mutex // guards the fields below; held only while sending, not while waiting for confirms
	conn   *amqp.Connection
	ch     *amqp.Channel
	closes chan *amqp.Error // ch's close notification: why it closed
	closed bool

	// afterSend, if set, runs after each message is sent and before its
	// confirm is awaited. Tests use it to break the connection mid-publish.
	afterSend func()
}

// NewPublisher connects immediately, so a wrong URL, credentials or topology
// fail at startup (wrapped in mq.ErrMisconfigured or mq.ErrUnavailable).
func NewPublisher(cfg Config, exchange string, opts PublisherOptions) (*Publisher, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if exchange == "" {
		return nil, errors.New("rabbitmq: empty exchange")
	}
	opts.setDefaults()
	if err := opts.Retry.Validate(); err != nil {
		return nil, fmt.Errorf("rabbitmq: Retry: %w", err)
	}
	p := &Publisher{cfg: cfg, exchange: exchange, opts: opts}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.connectLocked(); err != nil {
		return nil, classify(context.Background(), err)
	}
	return p, nil
}

// Publish sends m to the exchange with m.Key as routing key and waits for the
// broker's confirm. Messages without a matching binding are not lost: the
// exchange's alternate exchange routes them to the unroutable queue.
//
// A connection that breaks before the confirm is retried (reconnect, resend),
// so the broker may receive the message twice; consumers are idempotent.
func (p *Publisher) Publish(ctx context.Context, m mq.Message) error {
	msg := p.toPublishing(m) // once: every attempt sends the same timestamp
	_, err := backoff.Retry(ctx, p.opts.Retry, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, classify(ctx, p.publishOnce(ctx, m.Key, msg))
	}, isRetryable)
	return err
}

// publishOnce sends msg on the current channel (reconnecting if needed) and
// waits for its confirm.
func (p *Publisher) publishOnce(ctx context.Context, key string, msg amqp.Publishing) error {
	dc, ch, closes, err := p.send(ctx, key, msg)
	if err != nil {
		return err
	}
	if p.afterSend != nil {
		p.afterSend()
	}
	acked, err := dc.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("rabbitmq: wait for confirm: %w", err)
	}
	if acked {
		return nil
	}
	// Not acked: a real nack, or the channel closed before confirming. The
	// library reports both as false, so the channel state tells them apart.
	// It is marked closed (and its close reason sent) before pending
	// confirms are released, so this check doesn't race.
	if ch.IsClosed() {
		p.dropChannel(ch)
		select {
		case amqpErr, ok := <-closes:
			if ok && amqpErr != nil {
				return fmt.Errorf("rabbitmq: channel closed before confirm: %w", amqpErr)
			}
		default:
		}
		return fmt.Errorf("rabbitmq: channel closed before confirm: %w", amqp.ErrClosed)
	}
	return fmt.Errorf("%w: %w", mq.ErrRejected, ErrNotConfirmed)
}

// send publishes on the current channel and returns it with its close
// notifications, so the caller can tell why a confirm didn't arrive.
func (p *Publisher) send(ctx context.Context, key string, msg amqp.Publishing) (*amqp.DeferredConfirmation, *amqp.Channel, chan *amqp.Error, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, nil, nil, ErrClosed
	}
	if err := p.connectLocked(); err != nil {
		return nil, nil, nil, err
	}
	// mandatory=false: unroutable messages are handled by the alternate exchange.
	dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, p.exchange, key, false, false, msg)
	if err != nil {
		// The channel may be unusable now; the next attempt opens a new one.
		p.ch.Close()
		p.ch = nil
		return nil, nil, nil, fmt.Errorf("rabbitmq: publish: %w", err)
	}
	return dc, p.ch, p.closes, nil
}

// dropChannel forgets ch if it is still the current channel, so the next
// attempt opens a new one (and redials if the connection went with it).
func (p *Publisher) dropChannel(ch *amqp.Channel) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ch == ch {
		p.ch = nil
	}
}

// connectLocked makes sure there is an open confirm-mode channel,
// redialling the connection if it is gone. Must be called with p.mu held.
func (p *Publisher) connectLocked() error {
	if p.ch != nil && !p.ch.IsClosed() {
		return nil
	}
	p.ch = nil
	if p.conn == nil || p.conn.IsClosed() {
		conn, err := dial(p.cfg)
		if err != nil {
			return err
		}
		p.conn = conn
	}
	ch, err := p.conn.Channel()
	if err != nil {
		return p.dropConnLocked(fmt.Errorf("rabbitmq: open channel: %w", err))
	}
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		return p.dropConnLocked(fmt.Errorf("rabbitmq: enable confirms: %w", err))
	}
	p.ch = ch
	// Buffered: the library sends the close reason without blocking. Each
	// channel gets its own, so a reason always belongs to the channel it's read for.
	p.closes = ch.NotifyClose(make(chan *amqp.Error, 1))
	return nil
}

// dropConnLocked closes the connection so the next attempt redials, and returns err.
func (p *Publisher) dropConnLocked(err error) error {
	if p.conn != nil {
		p.conn.Close()
		p.conn = nil
	}
	return err
}

func (p *Publisher) toPublishing(m mq.Message) amqp.Publishing {
	contentType := m.ContentType
	if contentType == "" {
		contentType = "application/json"
	}
	ts := m.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	var headers amqp.Table
	if len(m.Headers) > 0 {
		headers = make(amqp.Table, len(m.Headers))
		for k, v := range m.Headers {
			headers[k] = v
		}
	}
	return amqp.Publishing{
		ContentType:  contentType,
		DeliveryMode: amqp.Persistent, // survives a broker restart (with durable quorum queues)
		MessageId:    m.ID,
		Type:         m.Type,
		Timestamp:    ts,
		AppId:        p.cfg.Name,
		Headers:      headers,
		Body:         m.Body,
	}
}

// Close closes the channel and the connection. Publish fails with ErrClosed afterwards.
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if p.ch != nil {
		p.ch.Close()
		p.ch = nil
	}
	if p.conn == nil {
		return nil
	}
	err := p.conn.Close()
	p.conn = nil
	if errors.Is(err, amqp.ErrClosed) {
		return nil
	}
	return err
}
