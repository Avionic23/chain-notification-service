package rabbit_mq

import (
	"context"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRoutingNames(t *testing.T) {
	tests := []struct{ chain, key, queue string }{
		{"eip155:1", "eip155.1", "blocks.eip155.1"},
		{"eip155:8453", "eip155.8453", "blocks.eip155.8453"},
		{"solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", "solana.5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", "blocks.solana.5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"},
	}
	for _, tt := range tests {
		if got := RoutingKey(tt.chain); got != tt.key {
			t.Errorf("RoutingKey(%q) = %q, want %q", tt.chain, got, tt.key)
		}
		if got := BlocksQueue(tt.chain); got != tt.queue {
			t.Errorf("BlocksQueue(%q) = %q, want %q", tt.chain, got, tt.queue)
		}
	}
	if got := DLQ("transfers"); got != "transfers.dlq" {
		t.Errorf("DLQ = %q", got)
	}
}

func TestTopologyValidate(t *testing.T) {
	bad := []Topology{
		{Chains: []string{"1"}},
		{Chains: []string{"eip155.1"}},
		{Chains: []string{"eip155:1", "eip155:1"}},
		{Chains: []string{"eip155:1"}, DeliveryLimit: -1},
	}
	for _, tp := range bad {
		if err := tp.Validate(); err == nil {
			t.Errorf("Validate(%+v) = nil, want error", tp)
		}
	}
	if err := (Topology{Chains: []string{"eip155:1", "eip155:31337"}}).Validate(); err != nil {
		t.Errorf("valid topology: %v", err)
	}
}

// Integration test against a real broker:
//
//	RABBITMQ_TEST_URL=amqp://notify:notify@localhost:5672/ go test ./message-queue/rabbit-mq/
//
// It declares the real topology with the local anvil chain (eip155:31337) and
// purges the queues it touches.
func TestTopologyDeclare(t *testing.T) {
	url := os.Getenv("RABBITMQ_TEST_URL")
	if url == "" {
		t.Skip("RABBITMQ_TEST_URL not set")
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ch.Close() })

	const chain = "eip155:31337"
	work, dlq := BlocksQueue(chain), DLQ(BlocksQueue(chain))
	tp := Topology{Chains: []string{chain}}

	// Idempotent: a second declaration with identical arguments is a no-op.
	for i := 0; i < 2; i++ {
		if err := tp.Declare(ch); err != nil {
			t.Fatalf("declare #%d: %v", i+1, err)
		}
	}
	purge := func() {
		for _, q := range []string{work, dlq, QueueUnroutable} {
			if _, err := ch.QueuePurge(q, false); err != nil {
				t.Fatalf("purge %s: %v", q, err)
			}
		}
	}
	purge()
	t.Cleanup(purge)

	publish := func(key, id string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := ch.PublishWithContext(ctx, ExchangeBlocks, key, false, false, amqp.Publishing{
			ContentType: "application/json", MessageId: id, Body: []byte(`{}`),
		}); err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
	}
	// waitGet polls a queue: routing and dead-lettering are asynchronous.
	waitGet := func(queue string) amqp.Delivery {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			d, ok, err := ch.Get(queue, false)
			if err != nil {
				t.Fatalf("get %s: %v", queue, err)
			}
			if ok {
				return d
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("no message in %s", queue)
		return amqp.Delivery{}
	}

	t.Run("routed to the chain queue", func(t *testing.T) {
		publish(RoutingKey(chain), "routed")
		d := waitGet(work)
		if d.MessageId != "routed" {
			t.Fatalf("got %q", d.MessageId)
		}
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("rejected goes to its DLQ", func(t *testing.T) {
		publish(RoutingKey(chain), "poison")
		if err := waitGet(work).Nack(false, false); err != nil {
			t.Fatal(err)
		}
		d := waitGet(dlq)
		if d.MessageId != "poison" {
			t.Fatalf("got %q", d.MessageId)
		}
		if deaths, ok := d.Headers["x-death"].([]any); !ok || len(deaths) == 0 {
			t.Fatalf("missing x-death header: %v", d.Headers)
		}
		d.Ack(false)
	})

	t.Run("unknown chain goes to unroutable", func(t *testing.T) {
		publish("eip155.999999", "lost")
		d := waitGet(QueueUnroutable)
		if d.MessageId != "lost" || d.RoutingKey != "eip155.999999" {
			t.Fatalf("got id=%q key=%q", d.MessageId, d.RoutingKey)
		}
		d.Ack(false)
	})
}
