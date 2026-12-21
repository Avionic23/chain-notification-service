package rabbit_mq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"notification-service/internal/backoff"
	mq "notification-service/message-queue"
)

func TestClassify(t *testing.T) {
	bg := context.Background()
	tests := []struct {
		name string
		err  error
		want error // sentinel; nil = returned unchanged
	}{
		{"wrong credentials", fmt.Errorf("rabbitmq: dial: %w", amqp.ErrCredentials), mq.ErrMisconfigured},
		{"no access to vhost", amqp.ErrVhost, mq.ErrMisconfigured},
		{"exchange not found", &amqp.Error{Code: amqp.NotFound, Reason: "NOT_FOUND - no exchange 'x'"}, mq.ErrMisconfigured},
		{"conflicting declare", &amqp.Error{Code: amqp.PreconditionFailed}, mq.ErrMisconfigured},
		{"vhost not allowed", &amqp.Error{Code: amqp.NotAllowed}, mq.ErrMisconfigured},
		{"channel closed", amqp.ErrClosed, mq.ErrUnavailable},
		{"connection forced (broker restart)", &amqp.Error{Code: amqp.ConnectionForced}, mq.ErrUnavailable},
		{"frame error", &amqp.Error{Code: amqp.FrameError}, mq.ErrUnavailable},
		{"dial refused", errors.New("rabbitmq: dial: dial tcp 127.0.0.1:1: connect: connection refused"), mq.ErrUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classify(bg, tt.err)
			for _, s := range []error{mq.ErrUnavailable, mq.ErrRejected, mq.ErrMisconfigured} {
				if errors.Is(got, s) != (s == tt.want) {
					t.Errorf("errors.Is(%v, %v) = %v", got, s, !(s == tt.want))
				}
			}
			if !errors.Is(got, tt.err) {
				t.Errorf("original error lost: %v", got)
			}
			if isRetryable(got) != (tt.want == mq.ErrUnavailable) {
				t.Errorf("isRetryable = %v", isRetryable(got))
			}
		})
	}
}

func TestClassifyPassesThrough(t *testing.T) {
	rejected := fmt.Errorf("%w: %w", mq.ErrRejected, ErrNotConfirmed)
	for _, err := range []error{nil, ErrClosed, rejected} {
		if got := classify(context.Background(), err); got != err {
			t.Errorf("classify(%v) = %v, want it unchanged", err, got)
		}
	}
	// Once the caller's context has ended, nothing is wrapped (or retried).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := classify(ctx, amqp.ErrClosed); got != amqp.ErrClosed || isRetryable(got) {
		t.Errorf("classify with done ctx = %v", got)
	}
}

func TestNewPublisherRejectsInvalidPolicy(t *testing.T) {
	_, err := NewPublisher(unreachable, ExchangeBlocks, PublisherOptions{Retry: backoff.Policy{Base: time.Second}})
	if err == nil {
		t.Fatal("invalid Retry policy accepted")
	}
}

func TestNewPublisherUnreachableIsUnavailable(t *testing.T) {
	_, err := NewPublisher(unreachable, ExchangeBlocks, PublisherOptions{})
	if !errors.Is(err, mq.ErrUnavailable) {
		t.Fatalf("got %v, want mq.ErrUnavailable", err)
	}
}

// ---- integration (RABBITMQ_TEST_URL) ----

var fastPublish = PublisherOptions{Retry: backoff.Policy{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond, Attempts: 3}}

func uniqueName(kind string) string { return fmt.Sprintf("test.%s.%08x", kind, rand.Uint32()) }

// withoutTopology: a publisher that declares nothing, like a service whose
// exchanges are owned by another one.
func (e env) withoutTopology() Config {
	cfg := e.cfg
	cfg.Topology = nil
	return cfg
}

// The connection breaks after the message was sent but before its confirm:
// the outcome is unknown, so Publish reconnects and sends again.
func TestPublishRetriesWhenConnectionBreaksBeforeConfirm(t *testing.T) {
	e := newEnv(t)
	p, err := NewPublisher(e.cfg, ExchangeBlocks, fastPublish)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	var sends atomic.Int32
	p.afterSend = func() {
		if sends.Add(1) == 1 {
			p.mu.Lock()
			p.conn.Close()
			p.mu.Unlock()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Publish(ctx, mq.Message{Key: testKey, ID: "retried", Body: []byte(`{}`)}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// Usually 2 sends. 1 is possible if the broker's confirm won the race
	// against the close; either way the caller saw success.
	t.Logf("sends: %d", sends.Load())
	if d, ok := e.get(t, testQueue); !ok || d.MessageId != "retried" {
		t.Fatalf("message not delivered (ok=%v)", ok)
	}
}

// A nack means the broker is overloaded: no retry inside, mq.ErrRejected out.
func TestPublishNackIsRejectedWithoutRetry(t *testing.T) {
	e := newEnv(t)
	exchange, queue := uniqueName("nack"), uniqueName("nack")
	if err := e.admin.ExchangeDeclare(exchange, amqp.ExchangeDirect, false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	// Holds one message; further publishes are nacked. Exclusive to the admin
	// connection (RabbitMQ 4 refuses transient shared queues); other
	// connections can still publish to it.
	if _, err := e.admin.QueueDeclare(queue, false, true, true, false, amqp.Table{
		"x-max-length": int64(1), "x-overflow": "reject-publish",
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.admin.QueueBind(queue, "k", exchange, false, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = e.admin.QueueDelete(queue, false, false, false)
		_ = e.admin.ExchangeDelete(exchange, false, false)
	})

	p, err := NewPublisher(e.withoutTopology(), exchange, fastPublish)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var sends atomic.Int32
	p.afterSend = func() { sends.Add(1) }

	ctx := context.Background()
	if err := p.Publish(ctx, mq.Message{Key: "k", Body: []byte(`1`)}); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	err = p.Publish(ctx, mq.Message{Key: "k", Body: []byte(`2`)})
	if !errors.Is(err, mq.ErrRejected) || !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("got %v, want mq.ErrRejected wrapping ErrNotConfirmed", err)
	}
	if n := sends.Load(); n != 2 {
		t.Errorf("sends = %d, want 2 (the nacked message must not be resent)", n)
	}
	// The channel is still fine after a nack.
	if _, err := e.admin.QueuePurge(queue, false); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, mq.Message{Key: "k", Body: []byte(`3`)}); err != nil {
		t.Fatalf("publish after nack: %v", err)
	}
}

func TestPublishToMissingExchangeIsMisconfigured(t *testing.T) {
	e := newEnv(t)
	p, err := NewPublisher(e.withoutTopology(), uniqueName("missing"), fastPublish)
	if err != nil {
		t.Fatal(err) // nothing is declared, so connecting succeeds
	}
	defer p.Close()
	var sends atomic.Int32
	p.afterSend = func() { sends.Add(1) }

	err = p.Publish(context.Background(), mq.Message{Key: "k", Body: []byte(`{}`)})
	if !errors.Is(err, mq.ErrMisconfigured) {
		t.Fatalf("got %v, want mq.ErrMisconfigured", err)
	}
	if n := sends.Load(); n != 1 {
		t.Errorf("sends = %d, want 1 (no retry)", n)
	}
}

func wrongPassword(t *testing.T, cfg Config) Config {
	t.Helper()
	u, err := url.Parse(cfg.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(u.User.Username(), "wrong-password")
	cfg.URL = u.String()
	return cfg
}

func TestNewPublisherWrongPasswordIsMisconfigured(t *testing.T) {
	e := newEnv(t)
	_, err := NewPublisher(wrongPassword(t, e.cfg), ExchangeBlocks, PublisherOptions{})
	if !errors.Is(err, mq.ErrMisconfigured) {
		t.Fatalf("got %v, want mq.ErrMisconfigured", err)
	}
}

func TestPublishCancelledContext(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := p.Publish(ctx, mq.Message{Key: testKey, Body: []byte(`{}`)})
	if !errors.Is(err, context.Canceled) || errors.Is(err, mq.ErrUnavailable) {
		t.Fatalf("got %v, want context.Canceled, unclassified", err)
	}
}

// A consumer whose queue doesn't exist stops at once instead of reconnecting.
func TestRunStopsAtOnceWhenMisconfigured(t *testing.T) {
	e := newEnv(t)
	cases := map[string]struct {
		cfg   Config
		queue string
	}{
		"missing queue":  {e.withoutTopology(), uniqueName("missing")},
		"wrong password": {wrongPassword(t, e.withoutTopology()), testQueue},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			// A reconnect would wait a minute, longer than the deadline, and Run
			// would then return nil at the deadline. Getting ErrMisconfigured
			// proves it stopped without reconnecting. (A wrong password takes a
			// few seconds: RabbitMQ delays its answer to failed logins.)
			opts := testOptions()
			opts.Reconnect = backoff.Policy{Base: time.Minute, Max: time.Minute}
			opts.Logger = slog.New(slog.DiscardHandler)
			c, err := NewConsumer(tc.cfg, tc.queue, opts)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := c.Run(ctx, noopHandler); !errors.Is(err, mq.ErrMisconfigured) {
				t.Fatalf("Run = %v, want mq.ErrMisconfigured", err)
			}
		})
	}
}
