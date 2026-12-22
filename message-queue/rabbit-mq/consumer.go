package rabbit_mq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"notification-service/internal/backoff"
	"runtime/debug"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "notification-service/message-queue"
)

var _ mq.Consumer = (*Consumer)(nil)

type ConsumerOptions struct {
	// Messages processed concurrently. Default 1.
	Workers int
	// Max unacknowledged messages the broker pushes to this consumer.
	// Default 2*Workers; never less than Workers.
	Prefetch int

	// On Retry the message is held for Retry.Delay(previous deliveries) before
	// it is requeued, so a transient outage does not burn through the delivery
	// limit in milliseconds. Attempts is ignored: the queue's x-delivery-limit
	// decides when a message is dead-lettered. A zero Policy means the default,
	// 1s doubling up to 30s with jitter 0.5: with the default delivery limit (10)
	// a failing message is retried for a few minutes before it is dead-lettered.
	Retry backoff.Policy

	// Delay between reconnect attempts after a lost connection. Attempts 0
	// retries until ctx is cancelled; otherwise Run gives up with an error after
	// that many failed connections in a row. A zero Policy means the default,
	// 1s doubling up to 30s with jitter 0.5, unlimited attempts.
	Reconnect backoff.Policy

	// How long Run waits for in-flight handlers after ctx is cancelled before
	// cancelling the context they were given. Default 30s.
	ShutdownTimeout time.Duration

	// Default slog.Default().
	Logger *slog.Logger
}

var defaultPolicy = backoff.Policy{Base: time.Second, Max: 30 * time.Second, Jitter: 0.5}

func (o *ConsumerOptions) setDefaults() {
	if o.Workers <= 0 {
		o.Workers = 1
	}
	if o.Prefetch <= 0 {
		o.Prefetch = 2 * o.Workers
	}
	o.Prefetch = max(o.Prefetch, o.Workers)
	if o.Retry == (backoff.Policy{}) {
		o.Retry = defaultPolicy
	}
	if o.Reconnect == (backoff.Policy{}) {
		o.Reconnect = defaultPolicy
	}
	if o.ShutdownTimeout <= 0 {
		o.ShutdownTimeout = 30 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
}

// Consumer consumes one queue with manual acknowledgements and calls a
// mq.Handler per message. It never declares anything itself: the queue comes
// from Config.Topology (or was declared by another service).
type Consumer struct {
	cfg   Config
	queue string
	opts  ConsumerOptions
	log   *slog.Logger
}

func NewConsumer(cfg Config, queue string, opts ConsumerOptions) (*Consumer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if queue == "" {
		return nil, errors.New("rabbitmq: empty queue")
	}
	opts.setDefaults()
	if err := opts.Retry.Validate(); err != nil {
		return nil, fmt.Errorf("rabbitmq: Retry: %w", err)
	}
	if err := opts.Reconnect.Validate(); err != nil {
		return nil, fmt.Errorf("rabbitmq: Reconnect: %w", err)
	}
	return &Consumer{
		cfg:   cfg,
		queue: queue,
		opts:  opts,
		log:   opts.Logger.With("component", "rabbitmq.consumer", "queue", queue),
	}, nil
}

// Run consumes until ctx is cancelled. Lost connections are re-established
// with backoff. On shutdown it stops taking new messages, lets in-flight
// handlers finish (up to ShutdownTimeout), and returns nil. Messages that were
// prefetched but not processed go back to the queue when the connection closes.
// It returns an error when it gives up reconnecting (Reconnect.Attempts), and
// at once, wrapping mq.ErrMisconfigured, when the broker refuses the setup
// (credentials, permissions, a missing queue): reconnecting can't fix that.
func (c *Consumer) Run(ctx context.Context, h mq.Handler) error {
	if h == nil {
		return errors.New("rabbitmq: nil handler")
	}
	// Handlers get a context that survives ctx's cancellation, so in-flight work
	// (a DB transaction) can finish; it is cancelled ShutdownTimeout later.
	hctx, hcancel := context.WithCancel(context.WithoutCancel(ctx))
	defer hcancel()
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(c.opts.ShutdownTimeout, hcancel) })
	defer stop()

	reconnect := backoff.New(c.opts.Reconnect)
	for {
		started := time.Now()
		err := c.session(ctx, hctx, h)
		if ctx.Err() != nil {
			return nil
		}
		if misconfigured(err) {
			// Wrong credentials, a missing queue, no permission: reconnecting
			// gives the same answer, so stop and let main exit non-zero.
			return fmt.Errorf("%w: consumer for queue %s: %w", mq.ErrMisconfigured, c.queue, err)
		}
		if time.Since(started) > time.Minute {
			reconnect.Reset() // the last session was healthy: start over
		}
		delay, ok := reconnect.Next()
		if !ok {
			// A failure, not a shutdown: main should exit non-zero so the
			// orchestrator restarts the process.
			return fmt.Errorf("rabbitmq: giving up reconnecting to queue %s: %w", c.queue, err)
		}
		c.log.Warn("consumer disconnected, reconnecting", "err", err, "in", delay)
		if backoff.Sleep(ctx, delay) != nil {
			return nil // ctx cancelled while waiting: a normal shutdown
		}
	}
}

// session runs one connection: connect, consume, and process until the
// connection fails or ctx is cancelled.
func (c *Consumer) session(ctx, hctx context.Context, h mq.Handler) error {
	conn, err := dial(c.cfg)
	if err != nil {
		return err
	}
	// Closing the connection returns every unacknowledged message to the queue.
	defer conn.Close()
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel: %w", err)
	}
	if err := ch.Qos(c.opts.Prefetch, 0, false); err != nil {
		return fmt.Errorf("set prefetch: %w", err)
	}
	tag := fmt.Sprintf("%s-%08x", c.cfg.Name, rand.Uint32())
	deliveries, err := ch.Consume(c.queue, tag, false /* manual ack */, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	c.log.Info("consuming", "workers", c.opts.Workers, "prefetch", c.opts.Prefetch)

	// On shutdown, tell the broker to stop pushing; workers finish what they hold.
	stopCancel := context.AfterFunc(ctx, func() { _ = ch.Cancel(tag, false) })
	defer stopCancel()

	var wg sync.WaitGroup
	for range c.opts.Workers {
		wg.Go(func() { c.work(ctx, hctx, deliveries, h) })
	}
	wg.Wait() // until deliveries is closed (connection lost / consumer cancelled) or ctx is done

	if ctx.Err() != nil {
		return nil
	}
	select {
	case amqpErr := <-connClosed:
		if amqpErr != nil {
			return amqpErr
		}
	default:
	}
	return errors.New("delivery channel closed")
}

func (c *Consumer) work(ctx, hctx context.Context, deliveries <-chan amqp.Delivery, h mq.Handler) {
	for {
		select {
		case <-ctx.Done():
			return
		case d, ok := <-deliveries:
			if !ok {
				return
			}
			if ctx.Err() != nil {
				// Shutting down: leave it unacknowledged; the broker requeues it
				// when the connection closes.
				return
			}
			c.handle(ctx, hctx, d, h)
		}
	}
}

// handle runs the handler and settles the delivery. It is the one place where
// outcomes are logged: handlers return their error instead of logging it.
func (c *Consumer) handle(ctx, hctx context.Context, d amqp.Delivery, h mq.Handler) {
	res, herr := c.call(hctx, d, h)
	attempt := deliveryCount(d) + 1
	log := c.log.With("id", d.MessageId, "type", d.Type, "key", d.RoutingKey, "attempt", attempt)
	pe, panicked := errors.AsType[*panicError](herr)
	if herr != nil {
		log = log.With("err", herr)
	}
	if panicked {
		log = log.With("stack", string(pe.stack))
	}

	var err error
	switch res {
	case mq.Ack:
		err = d.Ack(false)
	case mq.Reject:
		log.Error("message rejected, dead-lettering")
		err = d.Nack(false, false)
	default:
		switch {
		case res != mq.Retry:
			log.Error("handler returned an invalid result, retrying", "result", int(res))
		case panicked:
			log.Error("handler panicked, retrying")
		default:
			log.Warn("retrying message")
		}
		// Hold the message before requeueing it; skipped on shutdown.
		_ = backoff.Sleep(ctx, c.opts.Retry.Delay(attempt-1))
		err = d.Nack(false, true)
	}
	if err != nil {
		// The channel is gone; the broker redelivers the message anyway.
		log.Warn("acknowledgement failed", "result", res, "ack_err", err)
	}
}

// panicError is the error a recovered handler panic turns into.
type panicError struct {
	value any
	stack []byte
}

func (e *panicError) Error() string { return fmt.Sprintf("handler panicked: %v", e.value) }

// call runs the handler, turning a panic into Retry so one bad message cannot
// crash the process (the delivery limit stops it from looping forever).
func (c *Consumer) call(ctx context.Context, d amqp.Delivery, h mq.Handler) (res mq.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			res, err = mq.Retry, &panicError{value: r, stack: debug.Stack()}
		}
	}()
	return h(ctx, toMessage(d))
}

// deliveryCount is how many times the message was delivered before this
// delivery. Quorum queues track it in the x-delivery-count header.
func deliveryCount(d amqp.Delivery) int {
	switch v := d.Headers["x-delivery-count"].(type) {
	case int64:
		return int(v)
	case int32:
		return int(v)
	case int:
		return v
	}
	if d.Redelivered {
		return 1
	}
	return 0
}

func toMessage(d amqp.Delivery) mq.Message {
	var headers map[string]string
	for k, v := range d.Headers {
		if s, ok := v.(string); ok { // application headers; broker headers (x-death, ...) are tables/numbers
			if headers == nil {
				headers = make(map[string]string)
			}
			headers[k] = s
		}
	}
	return mq.Message{
		Key:         d.RoutingKey,
		Type:        d.Type,
		ID:          d.MessageId,
		ContentType: d.ContentType,
		Headers:     headers,
		Body:        d.Body,
		Timestamp:   d.Timestamp,
		Redelivered: d.Redelivered,
	}
}
