package main

// Component tests: the whole scanner, assembled by run as in production,
// against local Postgres, RabbitMQ and anvil (make up):
//
//	make test-integration
//
// They observe only the scanner's outputs: the block events on the blocks
// exchange (through a private queue bound next to the real one) and the
// cursor in chain_cursors.
//
// They use anvil's chain, eip155:31337, so its cursor is set aside while a
// test runs and restored afterwards. Don't run them while a local scanner is
// scanning the same chain: the two would fight over the cursor.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	gethrpc "github.com/ethereum/go-ethereum/rpc"
	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"notification-service/evm-service/internal/scanner"
	"notification-service/evm-service/internal/scanner/store"
	"notification-service/internal/backoff"
	"notification-service/internal/events"
	"notification-service/internal/postgres"
	mq "notification-service/message-queue"
	rabbitmq "notification-service/message-queue/rabbit-mq"
)

const anvilChain = "eip155:31337"

// Generous: anvil mines every 2s on its own, and CI machines are slow.
const waitTimeout = 30 * time.Second

type harness struct {
	cfg        config
	db         *postgres.DB
	node       *gethrpc.Client
	deliveries <-chan amqp.Delivery

	failedTicks atomic.Int64 // "scan failed, retrying" log records
}

// failureCounter counts the scanner's failed-tick log records and passes
// every record on.
type failureCounter struct {
	slog.Handler
	n *atomic.Int64
}

func (f failureCounter) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "scan failed, retrying" {
		f.n.Add(1)
	}
	return f.Handler.Handle(ctx, r)
}

// The scanner logs through log.With(...): keep counting on derived loggers.
func (f failureCounter) WithAttrs(as []slog.Attr) slog.Handler {
	return failureCounter{Handler: f.Handler.WithAttrs(as), n: f.n}
}

func (f failureCounter) WithGroup(name string) slog.Handler {
	return failureCounter{Handler: f.Handler.WithGroup(name), n: f.n}
}

// newHarness prepares anvil's chain for one test: chains row enabled, no
// cursor (so the scanner starts at the head), and a private queue receiving
// a copy of every block event of the chain.
func newHarness(t *testing.T) *harness {
	t.Helper()
	pgURL, amqpURL, rpcURL := os.Getenv("POSTGRES_TEST_URL"), os.Getenv("RABBITMQ_TEST_URL"), os.Getenv("ANVIL_TEST_URL")
	if pgURL == "" || amqpURL == "" || rpcURL == "" {
		t.Skip("POSTGRES_TEST_URL, RABBITMQ_TEST_URL and ANVIL_TEST_URL must all be set")
	}
	ctx := context.Background()
	h := &harness{cfg: config{
		Chain:       anvilChain,
		RPCURL:      rpcURL,
		PostgresURL: pgURL,
		AMQPURL:     amqpURL,
		// Polling fast keeps the tests short; everything else is default.
		Scanner: scanner.Options{PollInterval: 100 * time.Millisecond},
	}}

	h.db = testDB(t, pgURL)
	// The same row `make seed` creates.
	if _, err := h.db.Exec(ctx, `
		INSERT INTO chains (id, name, native_symbol, native_decimals, enabled)
		VALUES ($1, 'Anvil (local)', 'ETH', 18, true)
		ON CONFLICT (id) DO UPDATE SET enabled = true`, anvilChain); err != nil {
		t.Fatal(err)
	}
	setAsideCursor(t, h.db, anvilChain)

	node, err := gethrpc.DialContext(ctx, rpcURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Close)
	h.node = node

	h.deliveries = bindTestQueue(t, amqpURL, anvilChain)
	return h
}

func testDB(t *testing.T, url string) *postgres.DB {
	t.Helper()
	db, err := postgres.Connect(context.Background(), url, postgres.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

// setAsideCursor deletes the chain's cursor and puts the original back when
// the test ends, so a developer's local state survives the test.
func setAsideCursor(t *testing.T, db *postgres.DB, chain string) {
	t.Helper()
	ctx := context.Background()
	var (
		n    int64
		hash *string
	)
	err := db.QueryRow(ctx,
		`SELECT last_published_block, last_hash FROM chain_cursors WHERE chain = $1`, chain).Scan(&n, &hash)
	existed := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `DELETE FROM chain_cursors WHERE chain = $1`, chain); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		if _, err := db.Exec(ctx, `DELETE FROM chain_cursors WHERE chain = $1`, chain); err != nil {
			t.Errorf("restore cursor: %v", err)
			return
		}
		if existed {
			if _, err := db.Exec(ctx,
				`INSERT INTO chain_cursors (chain, last_published_block, last_hash) VALUES ($1, $2, $3)`,
				chain, n, hash); err != nil {
				t.Errorf("restore cursor: %v", err)
			}
		}
	})
}

// bindTestQueue declares the topology, then a private queue bound to the
// blocks exchange with the chain's routing key. The topic exchange delivers
// a copy to every bound queue, so the test sees each event without taking
// it from the real block queue. The queue is exclusive: the broker deletes
// it when the test's connection closes.
func bindTestQueue(t *testing.T, url, chain string) <-chan amqp.Delivery {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := (rabbitmq.Topology{Chains: []string{chain}}).Declare(ch); err != nil {
		t.Fatal(err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil) // server-named, exclusive
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(q.Name, rabbitmq.RoutingKey(chain), rabbitmq.ExchangeBlocks, false, nil); err != nil {
		t.Fatal(err)
	}
	deliveries, err := ch.Consume(q.Name, "", true, true, false, false, nil) // auto-ack
	if err != nil {
		t.Fatal(err)
	}
	return deliveries
}

// start runs the scanner like main does. The returned stop cancels it and
// returns run's result, or an error if the scanner had already exited on
// its own (it must keep running until stopped). stop is also called at
// cleanup, so a failing test never leaves a scanner running.
func (h *harness) start(t *testing.T) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	text := slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelDebug})
	log := slog.New(failureCounter{Handler: text, n: &h.failedTicks})
	go func() { done <- run(ctx, h.cfg, log) }()

	var (
		stopped bool
		result  error
	)
	stop = func() error {
		if stopped {
			return result
		}
		stopped = true
		select {
		case err := <-done:
			cancel()
			result = fmt.Errorf("scanner exited before it was stopped: %v", err)
			return result
		default:
		}
		cancel()
		select {
		case result = <-done:
		case <-time.After(waitTimeout):
			result = errors.New("scanner did not stop")
		}
		return result
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func (h *harness) head(t *testing.T) uint64 {
	t.Helper()
	var n hexutil.Uint64
	if err := h.node.CallContext(context.Background(), &n, "eth_blockNumber"); err != nil {
		t.Fatal(err)
	}
	return uint64(n)
}

func (h *harness) mine(t *testing.T, blocks int) {
	t.Helper()
	if err := h.node.CallContext(context.Background(), nil, "anvil_mine", hexutil.Uint64(blocks)); err != nil {
		t.Fatal(err)
	}
}

// receiveUntil collects block events until one reaches block, checking each
// message's envelope on the way.
func (h *harness) receiveUntil(t *testing.T, block uint64) []uint64 {
	t.Helper()
	var got []uint64
	deadline := time.After(waitTimeout)
	for {
		select {
		case d := <-h.deliveries:
			n := checkDelivery(t, d)
			got = append(got, n)
			if n >= block {
				return got
			}
		case <-deadline:
			t.Fatalf("no block event for block %d within %s; got %v", block, waitTimeout, got)
		}
	}
}

// drain collects the events still on their way, after the scanner stopped.
// Run returns only after every publish was confirmed, so they are already
// in the queue; a short quiet period means there are no more.
func (h *harness) drain(t *testing.T) []uint64 {
	t.Helper()
	var got []uint64
	for {
		select {
		case d := <-h.deliveries:
			got = append(got, checkDelivery(t, d))
		case <-time.After(500 * time.Millisecond):
			return got
		}
	}
}

func checkDelivery(t *testing.T, d amqp.Delivery) uint64 {
	t.Helper()
	var ev events.BlockEvent
	if err := json.Unmarshal(d.Body, &ev); err != nil {
		t.Fatalf("undecodable body %q: %v", d.Body, err)
	}
	if err := ev.Validate(); err != nil {
		t.Fatalf("invalid event %+v: %v", ev, err)
	}
	if ev.Chain != anvilChain || ev.Reason != events.BlockNew {
		t.Errorf("event = %+v, want a new block of %s", ev, anvilChain)
	}
	wantID := fmt.Sprintf("%s/%d/%s", anvilChain, ev.Number, events.BlockNew)
	if d.RoutingKey != rabbitmq.RoutingKey(anvilChain) || d.Type != events.BlockType ||
		d.MessageId != wantID || d.AppId != name || d.ContentType != "application/json" {
		t.Errorf("envelope: key=%q type=%q id=%q app=%q content=%q; want %q %q %q %q application/json",
			d.RoutingKey, d.Type, d.MessageId, d.AppId, d.ContentType,
			rabbitmq.RoutingKey(anvilChain), events.BlockType, wantID, name)
	}
	return ev.Number
}

// waitCursor waits until the scanner has saved a cursor at or past block.
// Seeing a block's event isn't enough before stopping the scanner: the
// broker delivers a message to queues before it sends the publisher its
// confirm, so the scanner may not know yet that the block was published.
func (h *harness) waitCursor(t *testing.T, block uint64) {
	t.Helper()
	st := store.New(h.db)
	deadline := time.Now().Add(waitTimeout)
	for {
		c, ok, err := st.Cursor(context.Background(), anvilChain)
		if err != nil {
			t.Fatal(err)
		}
		if ok && c.Number >= block {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cursor did not reach block %d within %s: %+v (saved: %v)", block, waitTimeout, c, ok)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// cursorAfterShutdown returns the saved cursor, checking it against last,
// the last block event received. Usually they are equal. They differ by one
// when shutdown cancelled a publish while it waited for the confirm: the
// broker may still have taken that block, but the scanner can't know, so it
// saved only the block before. That block is published again on restart:
// at-least-once, a duplicate and never a gap.
func (h *harness) cursorAfterShutdown(t *testing.T, last uint64) uint64 {
	t.Helper()
	c, ok, err := store.New(h.db).Cursor(context.Background(), anvilChain)
	if err != nil || !ok {
		t.Fatalf("cursor: %+v, %v, %v", c, ok, err)
	}
	if c.Number > last || c.Number+1 < last {
		t.Fatalf("cursor = %d, want the last published block %d (or the one before)", c.Number, last)
	}
	return c.Number
}

// checkContiguous fails unless nums is from, from+1, from+2, ...: no gaps,
// no duplicates, in order.
func checkContiguous(t *testing.T, nums []uint64, from uint64) {
	t.Helper()
	for i, n := range nums {
		if n != from+uint64(i) {
			t.Fatalf("block events not contiguous from %d: %v", from, nums)
		}
	}
}

// checkNoGaps is checkContiguous for at-least-once delivery: a block may
// arrive again (a publish whose confirm was lost is retried), but none is
// ever skipped, and the stream never jumps ahead of the next new block.
func checkNoGaps(t *testing.T, nums []uint64) {
	t.Helper()
	if len(nums) == 0 {
		t.Fatal("no block events")
	}
	highest := nums[0]
	for _, n := range nums[1:] {
		if n > highest+1 {
			t.Fatalf("block %d arrived right after %d: blocks in between skipped: %v", n, highest, nums)
		}
		highest = max(highest, n)
	}
}

// withHost returns rawURL with its host:port replaced, keeping the
// credentials and path.
func withHost(t *testing.T, rawURL, host string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Host = host
	return u.String()
}

// hostPort returns the host:port an AMQP URL points to.
func hostPort(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	if u.Port() == "" {
		return net.JoinHostPort(u.Hostname(), "5672")
	}
	return u.Host
}

func TestScannerSurvivesBrokerOutage(t *testing.T) {
	h := newHarness(t)
	// Only the scanner goes through the proxy; the test's own queue keeps a
	// direct connection and receives throughout.
	proxy := newTCPProxy(t, hostPort(t, h.cfg.AMQPURL))
	h.cfg.AMQPURL = withHost(t, h.cfg.AMQPURL, proxy.addr)
	// Retry failed ticks quickly, so the test doesn't wait out the default
	// 2s, 4s, 8s... backoff after the outage. Unlimited attempts as in prod.
	h.cfg.Scanner.Retry = backoff.Policy{Base: 100 * time.Millisecond, Max: 500 * time.Millisecond, Jitter: 0.5}

	stop := h.start(t)
	got := h.receiveUntil(t, h.head(t)) // publishing through the proxy

	// The outage: connections dropped, the broker's port refuses new ones.
	// Blocks keep coming meanwhile and must be published afterwards.
	proxy.Cut()
	h.mine(t, 3)
	deadline := time.Now().Add(waitTimeout)
	for h.failedTicks.Load() < 3 { // several failed ticks: the outage was noticed, not slept through
		if time.Now().After(deadline) {
			t.Fatalf("scanner did not report failed ticks during the outage (%d)", h.failedTicks.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	proxy.Restore(t)
	target := h.head(t)
	got = append(got, h.receiveUntil(t, target)...)
	h.waitCursor(t, target)

	// stop fails if the scanner gave up during the outage: a broker that is
	// down is something to wait out, never a reason to exit.
	if err := stop(); err != nil {
		t.Fatalf("run: %v", err)
	}
	got = append(got, h.drain(t)...)

	checkNoGaps(t, got)
	h.cursorAfterShutdown(t, slices.Max(got))
	t.Logf("%d failed ticks during the outage; %d block events, %d of them repeated",
		h.failedTicks.Load(), len(got), len(got)-len(slices.Compact(slices.Sorted(slices.Values(got)))))
}

func TestScannerPublishesNewBlocks(t *testing.T) {
	h := newHarness(t)
	before := h.head(t)
	stop := h.start(t)

	h.mine(t, 3)
	target := h.head(t)
	got := h.receiveUntil(t, target)
	h.waitCursor(t, target)

	if err := stop(); err != nil {
		t.Fatalf("run after cancel: %v", err)
	}
	got = append(got, h.drain(t)...)

	// The first tick starts at the head of that moment, which anvil may have
	// moved past the head read before starting.
	if got[0] < before {
		t.Fatalf("started at block %d, before the head %d", got[0], before)
	}
	checkContiguous(t, got, got[0])
	h.cursorAfterShutdown(t, got[len(got)-1])
}

func TestScannerResumesAfterRestart(t *testing.T) {
	h := newHarness(t)

	stop := h.start(t)
	head := h.head(t)
	first := h.receiveUntil(t, head)
	h.waitCursor(t, head)
	if err := stop(); err != nil {
		t.Fatalf("first run: %v", err)
	}
	first = append(first, h.drain(t)...)
	checkContiguous(t, first, first[0])
	saved := h.cursorAfterShutdown(t, first[len(first)-1])

	// Blocks mined while the scanner is down must not be skipped.
	h.mine(t, 5)
	target := h.head(t)

	stop = h.start(t)
	second := h.receiveUntil(t, target)
	h.waitCursor(t, target)
	if err := stop(); err != nil {
		t.Fatalf("second run: %v", err)
	}
	second = append(second, h.drain(t)...)

	// The restart continues right after the saved cursor: nothing skipped,
	// and nothing republished beyond the block shutdown may have cut off.
	checkContiguous(t, second, saved+1)
}

// testChain inserts a chains row with a random id for the duration of the test.
func testChain(t *testing.T, db *postgres.DB, enabled bool) string {
	t.Helper()
	id := fmt.Sprintf("eip155:9%08d", rand.IntN(1e8))
	if _, err := db.Exec(context.Background(),
		`INSERT INTO chains (id, name, native_symbol, native_decimals, enabled) VALUES ($1, 'test chain', 'TST', 18, $2)`,
		id, enabled); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.Exec(context.Background(), `DELETE FROM chains WHERE id = $1`, id) })
	return id
}

// runToFailure runs the scanner with a configuration it must refuse at
// startup, and returns run's error. Refusing means exiting promptly: a
// misconfiguration retried forever looks like a healthy, idle service.
func runToFailure(t *testing.T, cfg config) error {
	t.Helper()
	// RabbitMQ waits ~3s before closing a connection whose login failed (it
	// slows down password guessing), so a refusal is never instant.
	const promptly = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	began := time.Now()
	err := run(ctx, cfg, slog.New(slog.NewTextHandler(t.Output(), nil)))
	if err == nil {
		t.Fatal("run accepted the configuration")
	}
	took := time.Since(began)
	if took > promptly {
		t.Fatalf("run took %s to refuse the configuration, want under %s: %v", took, promptly, err)
	}
	t.Logf("refused in %s: %v", took.Round(time.Millisecond), err)
	return err
}

// The most dangerous mistake: a node of another chain behind the RPC URL
// would feed its blocks into the pipeline under the configured chain's name.
func TestRunRefusesANodeOfAnotherChain(t *testing.T) {
	h := newHarness(t)
	// Enabled and in the table, like eip155:1 from the migrations, but
	// private to this test.
	h.cfg.Chain = testChain(t, h.db, true)

	err := runToFailure(t, h.cfg) // RPCURL is still anvil's
	if want := "serves " + anvilChain + ", want " + h.cfg.Chain; !strings.Contains(err.Error(), want) {
		t.Fatalf("run = %v, want an error containing %q", err, want)
	}
	c, ok, err := store.New(h.db).Cursor(context.Background(), h.cfg.Chain)
	if err != nil || ok {
		t.Fatalf("cursor of %s: %+v, %v, %v; want none", h.cfg.Chain, c, ok, err)
	}
}

func TestRunRefusesWrongBrokerCredentials(t *testing.T) {
	h := newHarness(t)
	u, err := url.Parse(h.cfg.AMQPURL)
	if err != nil {
		t.Fatal(err)
	}
	const password = "not-the-password"
	u.User = url.UserPassword(u.User.Username(), password)
	h.cfg.AMQPURL = u.String()

	err = runToFailure(t, h.cfg)
	if !errors.Is(err, mq.ErrMisconfigured) {
		t.Fatalf("run = %v, want mq.ErrMisconfigured (never retried)", err)
	}
	if strings.Contains(err.Error(), password) {
		t.Fatalf("error leaks the password: %v", err)
	}
	if got := h.drain(t); len(got) > 0 {
		t.Fatalf("blocks published despite the refused connection: %v", got)
	}
}

func TestRunRefusesUnknownOrDisabledChain(t *testing.T) {
	pgURL := os.Getenv("POSTGRES_TEST_URL")
	if pgURL == "" {
		t.Skip("POSTGRES_TEST_URL not set")
	}
	disabled := testChain(t, testDB(t, pgURL), false)

	for _, tt := range []struct {
		chain, want string
	}{
		{"eip155:424242424242", "not in the chains table"},
		{disabled, "is disabled"},
	} {
		t.Run(tt.chain, func(t *testing.T) {
			// The chain is checked before the node and the broker are
			// contacted, so their URLs don't matter here.
			cfg := config{Chain: tt.chain, PostgresURL: pgURL, RPCURL: "http://127.0.0.1:1", AMQPURL: "amqp://127.0.0.1:1/"}
			ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
			defer cancel()
			err := run(ctx, cfg, slog.New(slog.DiscardHandler))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("run = %v, want an error containing %q", err, tt.want)
			}
		})
	}
}
