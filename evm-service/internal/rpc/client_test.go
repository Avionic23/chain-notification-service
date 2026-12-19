package rpc

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	gethrpc "github.com/ethereum/go-ethereum/rpc"

	"notification-service/internal/backoff"
)

var fastRetry = Options{
	Retry:   backoff.Policy{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond, Attempts: 3},
	Timeout: 2 * time.Second,
}

func TestNewValidatesArguments(t *testing.T) {
	ctx := context.Background()
	if _, err := New(ctx, "http://127.0.0.1:1", "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", fastRetry); err == nil {
		t.Error("non-EVM chain id accepted")
	}
	bad := fastRetry
	bad.Retry.Jitter = 2
	if _, err := New(ctx, "http://127.0.0.1:1", "eip155:1", bad); err == nil {
		t.Error("invalid retry policy accepted")
	}
}

func TestOptionsDefaults(t *testing.T) {
	var o Options
	o.setDefaults()
	if o.Retry != defaultPolicy || o.Timeout != 10*time.Second {
		t.Fatalf("defaults not applied: %+v", o)
	}
	if o.Retry.Attempts == 0 {
		t.Fatal("default policy must be bounded")
	}
}

// Port 1 refuses connections: the dial is lazy for HTTP, so the chain id
// call fails, is retried, and comes back classified as transient.
func TestNewConnectionRefusedIsTransient(t *testing.T) {
	start := time.Now()
	_, err := New(context.Background(), "http://127.0.0.1:1", "eip155:31337", fastRetry)
	if !errors.Is(err, ErrTransient) {
		t.Fatalf("got %v, want ErrTransient", err)
	}
	if !strings.Contains(err.Error(), "eth_chainId") || !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("error lacks op or cause: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Errorf("retries took %v; policy should bound them", time.Since(start))
	}
}

func TestNewStopsWhenCallerCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := New(ctx, "http://127.0.0.1:1", "eip155:31337", fastRetry)
	if err == nil || isRetryable(err) {
		t.Fatalf("got %v, want a non-retryable error", err)
	}
}

// Against local anvil (make chain-up): ANVIL_TEST_URL=http://localhost:8545
func anvilURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("ANVIL_TEST_URL")
	if u == "" {
		t.Skip("ANVIL_TEST_URL not set")
	}
	return u
}

func TestAnvilHead(t *testing.T) {
	c, err := New(context.Background(), anvilURL(t), "eip155:31337", fastRetry)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Head(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestAnvilWrongChain(t *testing.T) {
	_, err := New(context.Background(), anvilURL(t), "eip155:1", fastRetry)
	if err == nil || !strings.Contains(err.Error(), "serves eip155:31337, want eip155:1") {
		t.Fatalf("got %v", err)
	}
}

func TestAnvilHeaderByNumber(t *testing.T) {
	ctx := context.Background()
	c, err := New(ctx, anvilURL(t), "eip155:31337", fastRetry)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	head, err := c.Head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h, err := c.HeaderByNumber(ctx, head)
	if err != nil {
		t.Fatal(err)
	}
	if h.Number.Uint64() != head {
		t.Errorf("got header %d, want %d", h.Number, head)
	}
	genesis, err := c.HeaderByNumber(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if h.Number.Uint64() > 0 && h.ParentHash == (common.Hash{}) {
		t.Error("non-genesis header has no parent hash")
	}
	if genesis.Number.Sign() != 0 {
		t.Errorf("genesis number = %d", genesis.Number)
	}
}

// A block far past the head comes back as ErrNotFound after the retries.
func TestAnvilHeaderByNumberNotFound(t *testing.T) {
	ctx := context.Background()
	c, err := New(ctx, anvilURL(t), "eip155:31337", fastRetry)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	_, err = c.HeaderByNumber(ctx, 1<<40)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
	if !strings.Contains(err.Error(), "eth_getBlockByNumber 1099511627776") {
		t.Errorf("error doesn't name the block: %v", err)
	}
}

func TestParseTag(t *testing.T) {
	for _, s := range []string{"latest", "safe", "finalized"} {
		if tag, err := ParseTag(s); err != nil || string(tag) != s {
			t.Errorf("ParseTag(%q) = %q, %v", s, tag, err)
		}
	}
	for _, s := range []string{"", "pending", "earliest", "Safe", "12"} {
		if _, err := ParseTag(s); err == nil {
			t.Errorf("ParseTag(%q) accepted", s)
		}
	}
}

func TestHeaderByTagRejectsUnknownTag(t *testing.T) {
	c := &Client{} // never reaches the node
	if _, err := c.HeaderByTag(context.Background(), Tag("pending")); err == nil || isRetryable(err) {
		t.Fatalf("got %v, want a permanent error", err)
	}
}

// Mines enough blocks for anvil's safe and finalized tags to move away from
// genesis, then checks finalized <= safe <= latest.
func TestAnvilHeaderByTag(t *testing.T) {
	url := anvilURL(t)
	ctx := context.Background()
	raw, err := gethrpc.DialContext(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.CallContext(ctx, nil, "anvil_mine", "0x50"); err != nil { // 80 blocks
		t.Fatal(err)
	}

	c, err := New(ctx, url, "eip155:31337", fastRetry)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	nums := map[Tag]uint64{}
	for _, tag := range []Tag{Latest, Safe, Finalized} {
		h, err := c.HeaderByTag(ctx, tag)
		if err != nil {
			t.Fatalf("%s: %v", tag, err)
		}
		nums[tag] = h.Number.Uint64()
	}
	if !(nums[Finalized] <= nums[Safe] && nums[Safe] < nums[Latest]) {
		t.Fatalf("want finalized <= safe < latest, got %v", nums)
	}
	// The header is the block the tag pointed to, not a different one.
	h, err := c.HeaderByNumber(ctx, nums[Safe])
	if err != nil {
		t.Fatal(err)
	}
	if h.Number.Uint64() != nums[Safe] {
		t.Errorf("HeaderByNumber(%d) returned block %d", nums[Safe], h.Number)
	}
}
