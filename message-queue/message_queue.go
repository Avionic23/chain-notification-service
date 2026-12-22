// Package message_queue is the provider-neutral messaging contract.
//
// Services depend only on these types; adapters (rabbit-mq, an in-memory fake
// for tests, ...) implement them, and main decides which adapter is used.
// Delivery is at-least-once: a message can arrive more than once, so handlers
// must be idempotent.
package message_queue

import (
	"context"
	"errors"
	"time"
)

// Errors returned by adapters, wrapping the broker-specific cause. Callers
// decide with errors.Is, without knowing which broker is behind them.
var (
	// ErrUnavailable: the broker couldn't be reached, or the connection broke
	// before it confirmed, even after the adapter's own short retries. The
	// message may or may not have been delivered. Worth retrying later.
	ErrUnavailable = errors.New("mq: broker unavailable")
	// ErrRejected: the broker refused to take the message, typically because
	// it is overloaded (a full queue with reject-publish, a resource alarm).
	// Worth retrying later, with backoff; retrying at once makes it worse.
	ErrRejected = errors.New("mq: message rejected by broker")
	// ErrMisconfigured: the broker refuses this client's setup: credentials,
	// permissions, virtual host, a missing exchange or queue, or a declaration
	// that conflicts with what exists. Retrying can't help; a service should
	// stop and let someone fix the configuration.
	ErrMisconfigured = errors.New("mq: broker rejects configuration")
)

type Message struct {
	// Where the message goes: the routing key in RabbitMQ
	// (a topic / partition key on other brokers), e.g. "eip155.1".
	Key string
	// Message type and schema version, e.g. "block.v1".
	Type string
	// Unique id for tracing and log correlation.
	ID string
	// Defaults to "application/json" when publishing.
	ContentType string
	// Application headers.
	Headers map[string]string
	Body    []byte
	// When the message was produced. Set to now when publishing with a zero value.
	Timestamp time.Time

	// Consume only: the broker has delivered this message before
	// (an earlier Retry, or a consumer that died before acknowledging it).
	Redelivered bool
}

// Result tells the adapter what to do with a consumed message.
type Result int

const (
	// Ack: processed (or deliberately ignored). The broker forgets the message.
	Ack Result = iota + 1
	// Retry: a transient failure (database down, timeout). Delivered again
	// later, until the queue's delivery limit dead-letters it.
	Retry
	// Reject: a permanent failure (undecodable, invalid, unknown version).
	// Dead-lettered immediately; retrying cannot help.
	Reject
)

func (r Result) String() string {
	switch r {
	case Ack:
		return "ack"
	case Retry:
		return "retry"
	case Reject:
		return "reject"
	default:
		return "unknown"
	}
}

// Handler processes one message. The adapter owns the receive loop,
// acknowledgements, reconnects and shutdown, and calls the handler per message.
// Return Ack only after the work is durably done (committed, confirmed).
//
// The error is the cause of a Retry or Reject, wrapped with business context
// ("fetch block eip155:1/123: ..."). Handlers return it instead of logging it:
// the adapter logs every outcome once, with the transport details (message id,
// delivery count). The error is ignored when the result is Ack.
type Handler func(ctx context.Context, m Message) (Result, error)

type Publisher interface {
	// Publish returns nil only after the broker has taken responsibility for
	// the message. On error the outcome is unknown (it may still have been
	// delivered): retry, and rely on consumers being idempotent.
	//
	// Adapters retry short connection failures themselves. The errors that
	// reach the caller wrap ErrUnavailable, ErrRejected or ErrMisconfigured,
	// or are the context's error when ctx ended first.
	Publish(ctx context.Context, m Message) error
	Close() error
}

type Consumer interface {
	// Run consumes until ctx is cancelled, then waits for in-flight handlers
	// and returns nil. Connection failures are retried internally; an error
	// means the adapter gave up (ErrMisconfigured when retrying can't help).
	Run(ctx context.Context, h Handler) error
}
