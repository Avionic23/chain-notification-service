// Package message_queue is the provider-neutral messaging contract.
//
// Services depend only on these types; adapters (rabbit-mq, an in-memory fake
// for tests, ...) implement them, and main decides which adapter is used.
// Delivery is at-least-once: a message can arrive more than once, so handlers
// must be idempotent.
package message_queue

import (
	"context"
	"time"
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
	Publish(ctx context.Context, m Message) error
	Close() error
}

type Consumer interface {
	// Run consumes until ctx is cancelled, then waits for in-flight handlers
	// and returns nil. Connection failures are retried internally.
	Run(ctx context.Context, h Handler) error
}
