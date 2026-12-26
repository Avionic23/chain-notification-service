package rabbit_mq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"notification-service/internal/backoff"
	mq "notification-service/message-queue"
)

// Unit tests (no broker).

func TestDeliveryCount(t *testing.T) {
	tests := []struct {
		d    amqp.Delivery
		want int
	}{
		{amqp.Delivery{}, 0},
		{amqp.Delivery{Redelivered: true}, 1},
		{amqp.Delivery{Redelivered: true, Headers: amqp.Table{"x-delivery-count": int64(4)}}, 4},
	}
	for _, tt := range tests {
		if got := deliveryCount(tt.d); got != tt.want {
			t.Errorf("deliveryCount(%+v) = %d, want %d", tt.d, got, tt.want)
		}
	}
}

func TestToMessageKeepsOnlyStringHeaders(t *testing.T) {
	m := toMessage(amqp.Delivery{Headers: amqp.Table{
		"trace-id":         "abc",
		"x-delivery-count": int64(2),
		"x-death":          []any{amqp.Table{"reason": "rejected"}},
	}})
	if len(m.Headers) != 1 || m.Headers["trace-id"] != "abc" {
		t.Fatalf("headers = %v", m.Headers)
	}
}

// unreachable is a broker address that refuses connections immediately.
var unreachable = Config{URL: "amqp://guest:guest@127.0.0.1:1/", Name: "test"}

func TestNewConsumerDefaultPolicies(t *testing.T) {
	c, err := NewConsumer(unreachable, "q", ConsumerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if c.opts.Retry != defaultPolicy || c.opts.Reconnect != defaultPolicy {
		t.Fatalf("Retry = %+v, Reconnect = %+v, want %+v", c.opts.Retry, c.opts.Reconnect, defaultPolicy)
	}
}

func TestNewConsumerRejectsInvalidPolicies(t *testing.T) {
	bad := backoff.Policy{Base: time.Second} // Max unset: would mean zero delays
	if _, err := NewConsumer(unreachable, "q", ConsumerOptions{Retry: bad}); err == nil {
		t.Error("invalid Retry policy accepted")
	}
	if _, err := NewConsumer(unreachable, "q", ConsumerOptions{Reconnect: bad}); err == nil {
		t.Error("invalid Reconnect policy accepted")
	}
}

func noopHandler(context.Context, mq.Message) (mq.Result, error) { return mq.Ack, nil }

func TestRunGivesUpReconnectingWithError(t *testing.T) {
	c, err := NewConsumer(unreachable, "q", ConsumerOptions{
		Reconnect: backoff.Policy{Base: time.Millisecond, Max: time.Millisecond, Attempts: 3},
		Logger:    slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Run(ctx, noopHandler); err == nil {
		t.Fatal("Run returned nil after giving up; want an error so main exits non-zero")
	}
	if ctx.Err() != nil {
		t.Fatal("Run kept retrying past Reconnect.Attempts")
	}
}

func TestRunReturnsNilWhenCancelledDuringReconnectWait(t *testing.T) {
	c, err := NewConsumer(unreachable, "q", ConsumerOptions{
		Reconnect: backoff.Policy{Base: time.Minute, Max: time.Minute}, // long wait
		Logger:    slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, noopHandler) }()
	time.Sleep(100 * time.Millisecond) // the first dial has failed; Run is waiting
	cancel()
	if err := waitFor(t, done); err != nil {
		t.Fatalf("Run = %v, want nil on shutdown", err)
	}
}

// Integration tests against a real broker:
//
//	RABBITMQ_TEST_URL=amqp://notify:notify@localhost:5672/ go test ./message-queue/rabbit-mq/

// testChain is a chain no service scans, so these tests own its queues: they
// purge them and expect only their own messages there. Not anvil's
// eip155:31337: the scanner's component tests publish to that chain's queue
// at the same time (go test runs packages in parallel).
const testChain = "eip155:900001"

var (
	testQueue = BlocksQueue(testChain)
	testKey   = RoutingKey(testChain)
)

type env struct {
	cfg   Config
	admin *amqp.Channel // for purging and inspecting queues
}

func newEnv(t *testing.T) env {
	t.Helper()
	url := os.Getenv("RABBITMQ_TEST_URL")
	if url == "" {
		t.Skip("RABBITMQ_TEST_URL not set")
	}
	cfg := Config{URL: url, Name: "test-" + t.Name(), Topology: &Topology{Chains: []string{testChain}}}
	conn, err := dial(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	admin, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	e := env{cfg: cfg, admin: admin}
	e.purge(t)
	t.Cleanup(func() { e.purge(t) })
	return e
}

func (e env) purge(t *testing.T) {
	t.Helper()
	for _, q := range []string{testQueue, DLQ(testQueue), QueueUnroutable} {
		if _, err := e.admin.QueuePurge(q, false); err != nil {
			t.Fatalf("purge %s: %v", q, err)
		}
	}
}

// get polls a queue for one message (routing and dead-lettering are asynchronous).
func (e env) get(t *testing.T, queue string) (amqp.Delivery, bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		d, ok, err := e.admin.Get(queue, true)
		if err != nil {
			t.Fatalf("get %s: %v", queue, err)
		}
		if ok {
			return d, true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return amqp.Delivery{}, false
}

// expectEmpty checks that a queue has no ready messages. Call it after the
// consumer has stopped: unacked messages are requeued when its connection closes.
func (e env) expectEmpty(t *testing.T, queue string) {
	t.Helper()
	time.Sleep(300 * time.Millisecond) // let the broker requeue anything left unacked
	d, ok, err := e.admin.Get(queue, true)
	if err != nil {
		t.Fatalf("get %s: %v", queue, err)
	}
	if ok {
		t.Fatalf("%s is not empty: found %q", queue, d.MessageId)
	}
}

func (e env) publisher(t *testing.T) *Publisher {
	t.Helper()
	p, err := NewPublisher(e.cfg, ExchangeBlocks, PublisherOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}

func (e env) publish(t *testing.T, p *Publisher, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Publish(ctx, mq.Message{Key: testKey, Type: "block.v1", ID: id, Body: []byte(`{}`)}); err != nil {
		t.Fatalf("publish %s: %v", id, err)
	}
}

// testOptions are fast timings for tests.
func testOptions() ConsumerOptions {
	return ConsumerOptions{
		Retry:           backoff.Policy{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond, Jitter: 0.5},
		Reconnect:       backoff.Policy{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond, Jitter: 0.5},
		ShutdownTimeout: 5 * time.Second,
		Logger:          slog.New(slog.DiscardHandler),
	}
}

// consume runs a consumer with fast test timings until the returned stop is called.
func (e env) consume(t *testing.T, h mq.Handler) (stop func()) {
	t.Helper()
	return e.consumeWith(t, testOptions(), h)
}

func (e env) consumeWith(t *testing.T, opts ConsumerOptions, h mq.Handler) (stop func()) {
	t.Helper()
	c, err := NewConsumer(e.cfg, testQueue, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, h) }()
	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return after cancel")
		}
	}
	t.Cleanup(stop)
	return stop
}

func waitFor[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
		var zero T
		return zero
	}
}

func TestPublishConsumeAck(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)

	got := make(chan mq.Message, 1)
	stop := e.consume(t, func(ctx context.Context, m mq.Message) (mq.Result, error) {
		got <- m
		return mq.Ack, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	want := mq.Message{
		Key:     testKey,
		Type:    "block.v1",
		ID:      "eip155:31337:42:new",
		Headers: map[string]string{"trace-id": "t-1"},
		Body:    []byte(`{"v":1,"chain":"eip155:31337","number":42,"reason":"new"}`),
	}
	if err := p.Publish(ctx, want); err != nil {
		t.Fatal(err)
	}

	m := waitFor(t, got)
	if m.Key != want.Key || m.Type != want.Type || m.ID != want.ID || string(m.Body) != string(want.Body) {
		t.Fatalf("got %+v", m)
	}
	if m.ContentType != "application/json" || m.Headers["trace-id"] != "t-1" || m.Timestamp.IsZero() || m.Redelivered {
		t.Fatalf("properties not set: %+v", m)
	}

	stop()
	e.expectEmpty(t, testQueue)
}

func TestRejectDeadLetters(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)
	var calls atomic.Int32
	e.consume(t, func(ctx context.Context, m mq.Message) (mq.Result, error) {
		calls.Add(1)
		return mq.Reject, errors.New("invalid message")
	})

	e.publish(t, p, "poison")

	d, ok := e.get(t, DLQ(testQueue))
	if !ok || d.MessageId != "poison" {
		t.Fatalf("message not dead-lettered (ok=%v id=%q)", ok, d.MessageId)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("handler called %d times, want 1 (Reject must not retry)", n)
	}
}

func TestRejectIsLoggedOnceWithHandlerError(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)

	var buf bytes.Buffer
	opts := testOptions()
	opts.Logger = slog.New(slog.NewJSONHandler(&buf, nil))
	stop := e.consumeWith(t, opts, func(ctx context.Context, m mq.Message) (mq.Result, error) {
		return mq.Reject, errors.New("decode block event: unexpected end of JSON input")
	})

	e.publish(t, p, "bad-json")
	if _, ok := e.get(t, DLQ(testQueue)); !ok {
		t.Fatal("message not dead-lettered")
	}
	stop() // Run has returned: buf is no longer written to

	var rejected []map[string]any
	for line := range bytes.Lines(buf.Bytes()) {
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if rec["msg"] == "message rejected, dead-lettering" {
			rejected = append(rejected, rec)
		}
	}
	if len(rejected) != 1 {
		t.Fatalf("got %d reject log lines, want 1:\n%s", len(rejected), buf.String())
	}
	rec := rejected[0]
	if rec["level"] != "ERROR" || rec["id"] != "bad-json" || rec["attempt"] != float64(1) ||
		rec["err"] != "decode block event: unexpected end of JSON input" {
		t.Fatalf("reject log line = %v", rec)
	}
}

func TestRetryRedelivers(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)
	got := make(chan mq.Message, 2)
	var calls atomic.Int32
	e.consume(t, func(ctx context.Context, m mq.Message) (mq.Result, error) {
		got <- m
		if calls.Add(1) == 1 {
			return mq.Retry, errors.New("transient failure")
		}
		return mq.Ack, nil
	})

	e.publish(t, p, "flaky")

	if first := waitFor(t, got); first.Redelivered {
		t.Fatal("first delivery marked as redelivered")
	}
	if second := waitFor(t, got); !second.Redelivered || second.ID != "flaky" {
		t.Fatalf("second delivery = %+v, want the same message redelivered", second)
	}
}

func TestRetryWaitsForPolicyDelay(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)

	const delay = 300 * time.Millisecond
	opts := testOptions()
	opts.Retry = backoff.Policy{Base: delay, Max: delay} // no jitter: exactly 300ms
	seen := make(chan time.Time, 2)
	var calls atomic.Int32
	e.consumeWith(t, opts, func(ctx context.Context, m mq.Message) (mq.Result, error) {
		seen <- time.Now()
		if calls.Add(1) == 1 {
			return mq.Retry, errors.New("transient failure")
		}
		return mq.Ack, nil
	})

	e.publish(t, p, "delayed-retry")

	first, second := waitFor(t, seen), waitFor(t, seen)
	if gap := second.Sub(first); gap < delay {
		t.Fatalf("redelivered after %v, want at least %v", gap, delay)
	}
}

func TestPanicIsRetried(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)
	acked := make(chan string, 1)
	var calls atomic.Int32
	e.consume(t, func(ctx context.Context, m mq.Message) (mq.Result, error) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		acked <- m.ID
		return mq.Ack, nil
	})

	e.publish(t, p, "panics-once")

	if id := waitFor(t, acked); id != "panics-once" {
		t.Fatalf("got %q", id)
	}
}

func TestGracefulShutdownFinishesInFlight(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)

	started := make(chan struct{})
	release := make(chan struct{})
	handlerErr := make(chan error, 1)
	stop := e.consume(t, func(ctx context.Context, m mq.Message) (mq.Result, error) {
		close(started)
		<-release
		handlerErr <- ctx.Err() // must still be usable after Run's ctx was cancelled
		return mq.Ack, nil
	})

	e.publish(t, p, "in-flight")
	waitFor(t, started)

	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	time.Sleep(200 * time.Millisecond) // shutdown has begun while the handler is still running
	select {
	case <-stopped:
		t.Fatal("Run returned before the in-flight handler finished")
	default:
	}
	close(release)
	waitFor(t, stopped)

	if err := waitFor(t, handlerErr); err != nil {
		t.Fatalf("handler context cancelled during graceful shutdown: %v", err)
	}
	e.expectEmpty(t, testQueue)
}

func TestPublisherReconnects(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)

	p.mu.Lock()
	p.conn.Close() // simulate a lost connection
	p.mu.Unlock()

	e.publish(t, p, "after-reconnect")
	if d, ok := e.get(t, testQueue); !ok || d.MessageId != "after-reconnect" {
		t.Fatalf("message not delivered after reconnect (ok=%v)", ok)
	}
}

func TestPublishUnroutableIsNotLost(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Publish(ctx, mq.Message{Key: "eip155.999999", ID: "unknown-chain", Body: []byte(`{}`)}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if d, ok := e.get(t, QueueUnroutable); !ok || d.MessageId != "unknown-chain" {
		t.Fatalf("message not in unroutable (ok=%v)", ok)
	}
}

func TestPublishAfterClose(t *testing.T) {
	e := newEnv(t)
	p := e.publisher(t)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	err := p.Publish(context.Background(), mq.Message{Key: testKey, Body: []byte(`{}`)})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
}
