package rabbit_mq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "notification-service/message-queue"
)

var (
	// ErrNotConfirmed: the broker nacked the message, or the channel closed
	// before it confirmed. The message may or may not have been delivered.
	ErrNotConfirmed = errors.New("rabbitmq: publish not confirmed")
	ErrClosed       = errors.New("rabbitmq: publisher closed")
)

var _ mq.Publisher = (*Publisher)(nil)

// Publisher publishes to one exchange with publisher confirms.
// Safe for concurrent use. It never declares anything itself: the exchange
// comes from Config.Topology (or was declared by another service).
//
// After a failure the next Publish reconnects. Publish itself does not retry:
// the caller decides (e.g. the scanner must not advance its cursor).
type Publisher struct {
	cfg      Config
	exchange string

	mu     sync.Mutex // guards the fields below; held only while sending, not while waiting for confirms
	conn   *amqp.Connection
	ch     *amqp.Channel
	closed bool
}

// NewPublisher connects immediately, so a wrong URL or topology fails at startup.
func NewPublisher(cfg Config, exchange string) (*Publisher, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if exchange == "" {
		return nil, errors.New("rabbitmq: empty exchange")
	}
	p := &Publisher{cfg: cfg, exchange: exchange}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.connectLocked(); err != nil {
		return nil, err
	}
	return p, nil
}

// Publish sends m to the exchange with m.Key as routing key and waits for the
// broker's confirm. Messages without a matching binding are not lost: the
// exchange's alternate exchange routes them to the unroutable queue.
func (p *Publisher) Publish(ctx context.Context, m mq.Message) error {
	dc, err := p.send(ctx, m.Key, p.toPublishing(m))
	if err != nil {
		return err
	}
	acked, err := dc.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("rabbitmq: wait for confirm: %w", err)
	}
	if !acked {
		return ErrNotConfirmed
	}
	return nil
}

func (p *Publisher) send(ctx context.Context, key string, msg amqp.Publishing) (*amqp.DeferredConfirmation, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrClosed
	}
	if err := p.connectLocked(); err != nil {
		return nil, err
	}
	// mandatory=false: unroutable messages are handled by the alternate exchange.
	dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, p.exchange, key, false, false, msg)
	if err != nil {
		// The channel may be unusable now; the next Publish opens a new one.
		p.ch.Close()
		p.ch = nil
		return nil, fmt.Errorf("rabbitmq: publish: %w", err)
	}
	return dc, nil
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
