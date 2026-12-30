package scanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/jackc/pgx/v5/pgconn"

	"notification-service/evm-service/internal/rpc"
	"notification-service/evm-service/internal/scanner/store"
	"notification-service/internal/backoff"
	"notification-service/internal/events"
	mq "notification-service/message-queue"
)

const (
	testChain = "eip155:31337"
	testKey   = "eip155.31337"
)

// fakeStore keeps the cursor in memory. Like store.Store it fails on a done
// context and refuses to move the cursor backwards.
type fakeStore struct {
	mu      sync.Mutex
	cur     *store.Cursor
	saves   []store.Cursor
	loadErr error
	saveErr error
	flaky   func() error // if set and non-nil, a save fails with it
}

func (f *fakeStore) Cursor(ctx context.Context, _ string) (store.Cursor, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return store.Cursor{}, false, err
	}
	if f.loadErr != nil {
		return store.Cursor{}, false, f.loadErr
	}
	if f.cur == nil {
		return store.Cursor{}, false, nil
	}
	return *f.cur, true, nil
}

func (f *fakeStore) SaveCursor(ctx context.Context, _ string, c store.Cursor) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.saveErr != nil {
		return f.saveErr
	}
	if f.flaky != nil {
		if err := f.flaky(); err != nil {
			return err
		}
	}
	if f.cur != nil && f.cur.Number > c.Number {
		return fmt.Errorf("%w: at %d, asked %d", store.ErrCursorRegressed, f.cur.Number, c.Number)
	}
	f.cur = &c
	f.saves = append(f.saves, c)
	return nil
}

func (f *fakeStore) cursor() (store.Cursor, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cur == nil {
		return store.Cursor{}, false
	}
	return *f.cur, true
}

func (f *fakeStore) saved() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ns []uint64
	for _, c := range f.saves {
		ns = append(ns, c.Number)
	}
	return ns
}

// fakeNode returns a header at head; errs are returned first, one per call.
type fakeNode struct {
	mu   sync.Mutex
	head uint64
	tags []rpc.Tag
	errs []error
}

func (f *fakeNode) HeaderByTag(_ context.Context, tag rpc.Tag) (*types.Header, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tags = append(f.tags, tag)
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		return nil, err
	}
	return &types.Header{Number: new(big.Int).SetUint64(f.head), Difficulty: big.NewInt(0)}, nil
}

func (f *fakeNode) setHead(n uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.head = n
}

// fakePublisher records the blocks the "broker" confirmed.
//   - failAt/err: publishing that block fails with err (once, unless sticky).
//   - hangAt: publishing that block waits until its context ends, like a
//     confirm that never comes (once). hanging is closed when it starts.
//   - flaky: if set and it returns an error, the publish fails with it.
type fakePublisher struct {
	mu      sync.Mutex
	msgs    []mq.Message
	nums    []uint64 // block numbers of msgs
	failAt  uint64
	err     error
	sticky  bool
	hangAt  uint64
	hanging chan struct{}
	flaky   func() error
}

func (f *fakePublisher) Publish(ctx context.Context, m mq.Message) error {
	var ev events.BlockEvent
	if err := json.Unmarshal(m.Body, &ev); err != nil {
		return err
	}
	f.mu.Lock()
	if f.hangAt != 0 && ev.Number == f.hangAt {
		f.hangAt = 0
		if f.hanging != nil {
			close(f.hanging)
		}
		f.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.err != nil && ev.Number == f.failAt {
		err := f.err
		if !f.sticky {
			f.err = nil
		}
		return err
	}
	if f.flaky != nil {
		if err := f.flaky(); err != nil {
			return err
		}
	}
	f.msgs = append(f.msgs, m)
	f.nums = append(f.nums, ev.Number)
	return nil
}

func (f *fakePublisher) Close() error { return nil }

func (f *fakePublisher) numbers() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.nums)
}

func seq(from, to uint64) []uint64 {
	var ns []uint64
	for n := from; n <= to; n++ {
		ns = append(ns, n)
	}
	return ns
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// fastOptions: no real waiting between ticks.
func fastOptions(batch int) Options {
	return Options{
		BatchSize:    batch,
		PollInterval: time.Millisecond,
		Retry:        backoff.Policy{Base: time.Millisecond, Max: time.Millisecond},
		Logger:       quiet,
	}
}

func newTestScanner(t *testing.T, st *fakeStore, node *fakeNode, pub *fakePublisher, opts Options) *Scanner {
	t.Helper()
	s, err := New(st, node, pub, testChain, testKey, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// --- construction ---

func TestNewValidates(t *testing.T) {
	st, node, pub := &fakeStore{}, &fakeNode{}, &fakePublisher{}
	tests := []struct {
		name       string
		chain, key string
		opts       Options
	}{
		{"not EVM", "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", "solana.x", Options{}},
		{"key and chain swapped", testKey, testChain, Options{}},
		{"empty key", testChain, "", Options{}},
		{"unknown tag", testChain, testKey, Options{Tag: "pending"}},
		{"invalid retry", testChain, testKey, Options{Retry: backoff.Policy{Base: time.Second}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := New(st, node, pub, tt.chain, tt.key, tt.opts); err == nil {
				t.Fatal("New: no error")
			}
		})
	}
}

func TestOptionsDefaults(t *testing.T) {
	var o Options
	o.setDefaults()
	if o.Tag != rpc.Latest || o.PollInterval != 2*time.Second || o.BatchSize != 100 ||
		o.StoreTimeout != 5*time.Second || o.PublishTimeout != 10*time.Second ||
		o.Retry != defaultPolicy || o.Logger == nil {
		t.Fatalf("defaults: %+v", o)
	}
}

// --- position ---

func TestFirstTickStartsAtHead(t *testing.T) {
	st, node, pub := &fakeStore{}, &fakeNode{head: 500}, &fakePublisher{}
	s := newTestScanner(t, st, node, pub, fastOptions(10))

	more, err := s.tick(context.Background())
	if err != nil || more {
		t.Fatalf("tick: more=%v err=%v", more, err)
	}
	if got := pub.numbers(); !slices.Equal(got, []uint64{500}) {
		t.Fatalf("published %v, want [500]", got)
	}
	cur, _ := st.cursor()
	if cur.Number != 500 || cur.Hash == "" {
		t.Fatalf("cursor %+v, want 500 with the head's hash", cur)
	}
}

// Found by the component test: a first run whose first publish failed had
// no cursor yet, so the retry started at the new head and skipped the
// blocks mined in between.
func TestFirstRunKeepsItsStartUntilACursorIsSaved(t *testing.T) {
	st, node := &fakeStore{}, &fakeNode{head: 500}
	pub := &fakePublisher{failAt: 500, err: fmt.Errorf("%w: reset", mq.ErrUnavailable)} // fails once
	s := newTestScanner(t, st, node, pub, fastOptions(10))

	if _, err := s.tick(context.Background()); !errors.Is(err, mq.ErrUnavailable) {
		t.Fatalf("first tick: %v, want ErrUnavailable", err)
	}
	if _, ok := st.cursor(); ok {
		t.Fatal("cursor saved although nothing was published")
	}

	// A lagging node reports a head below the start: wait, publish nothing.
	node.setHead(498)
	if more, err := s.tick(context.Background()); err != nil || more || len(pub.numbers()) != 0 || len(st.saves) != 0 {
		t.Fatalf("behind the start: more=%v err=%v published=%v saved=%v", more, err, pub.numbers(), st.saved())
	}

	node.setHead(503)
	if _, err := s.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := pub.numbers(); !slices.Equal(got, seq(500, 503)) {
		t.Fatalf("published %v, want 500..503 (the start chosen on the first tick)", got)
	}
	if cur, _ := st.cursor(); cur.Number != 503 {
		t.Fatalf("cursor %d, want 503", cur.Number)
	}
}

func TestPublishedMessage(t *testing.T) {
	st, node, pub := &fakeStore{cur: &store.Cursor{Number: 41}}, &fakeNode{head: 42}, &fakePublisher{}
	s := newTestScanner(t, st, node, pub, fastOptions(10))
	if _, err := s.tick(context.Background()); err != nil {
		t.Fatal(err)
	}

	m := pub.msgs[0]
	if m.Key != testKey || m.Type != events.BlockType || m.ID != "eip155:31337/42/new" {
		t.Errorf("message key=%q type=%q id=%q", m.Key, m.Type, m.ID)
	}
	var ev events.BlockEvent
	if err := json.Unmarshal(m.Body, &ev); err != nil {
		t.Fatal(err)
	}
	want := events.BlockEvent{V: events.BlockVersion, Chain: testChain, Number: 42, Reason: events.BlockNew}
	if ev != want {
		t.Errorf("event %+v, want %+v", ev, want)
	}
	if err := ev.Validate(); err != nil {
		t.Errorf("published an invalid event: %v", err)
	}
}

func TestTickCatchesUpInBatches(t *testing.T) {
	st := &fakeStore{cur: &store.Cursor{Number: 10}}
	node, pub := &fakeNode{head: 35}, &fakePublisher{}
	s := newTestScanner(t, st, node, pub, fastOptions(10))

	var mores []bool
	for range 3 {
		more, err := s.tick(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		mores = append(mores, more)
	}
	if !slices.Equal(mores, []bool{true, true, false}) {
		t.Errorf("more = %v, want [true true false]", mores)
	}
	if got := pub.numbers(); !slices.Equal(got, seq(11, 35)) {
		t.Errorf("published %v, want 11..35", got)
	}
	if got := st.saved(); !slices.Equal(got, []uint64{20, 30, 35}) {
		t.Errorf("saved %v, want [20 30 35]", got)
	}
	// The hash is known only when the batch ends at the head.
	if st.saves[0].Hash != "" || st.saves[2].Hash == "" {
		t.Errorf("hashes: %q, %q", st.saves[0].Hash, st.saves[2].Hash)
	}
}

func TestTickCursorAtOrAheadOfHeadWaits(t *testing.T) {
	for _, cursor := range []uint64{100, 120} {
		t.Run(fmt.Sprint(cursor), func(t *testing.T) {
			st := &fakeStore{cur: &store.Cursor{Number: cursor}}
			node, pub := &fakeNode{head: 100}, &fakePublisher{}
			s := newTestScanner(t, st, node, pub, fastOptions(10))

			for range 3 { // repeated ticks while waiting
				more, err := s.tick(context.Background())
				if err != nil || more {
					t.Fatalf("tick: more=%v err=%v", more, err)
				}
			}
			if len(pub.msgs) != 0 || len(st.saves) != 0 {
				t.Fatalf("published %v, saved %v; want nothing", pub.numbers(), st.saved())
			}
			if s.ahead != (cursor > 100) {
				t.Errorf("ahead = %v", s.ahead)
			}

			// The chain catches up: scanning resumes after the cursor.
			node.setHead(cursor + 2)
			if _, err := s.tick(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := pub.numbers(); !slices.Equal(got, seq(cursor+1, cursor+2)) {
				t.Errorf("published %v", got)
			}
			if s.ahead {
				t.Error("ahead still set after resuming")
			}
		})
	}
}

func TestCursorAheadIsLoggedOnce(t *testing.T) {
	logs := &countingHandler{}
	st := &fakeStore{cur: &store.Cursor{Number: 120}}
	opts := fastOptions(10)
	opts.Logger = slog.New(logs)
	s := newTestScanner(t, st, &fakeNode{head: 100}, &fakePublisher{}, opts)

	for range 5 {
		if _, err := s.tick(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := logs.count(slog.LevelWarn); got != 1 {
		t.Errorf("%d warnings over 5 ticks, want 1", got)
	}
}

func TestTickUsesConfiguredTag(t *testing.T) {
	st, node, pub := &fakeStore{}, &fakeNode{head: 1}, &fakePublisher{}
	opts := fastOptions(10)
	opts.Tag = rpc.Finalized
	s := newTestScanner(t, st, node, pub, opts)
	if _, err := s.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(node.tags, []rpc.Tag{rpc.Finalized}) {
		t.Errorf("tags %v", node.tags)
	}
}

// --- partial failure, timeouts, shutdown ---

func TestTickPublishFailureSavesProgress(t *testing.T) {
	st := &fakeStore{cur: &store.Cursor{Number: 10}}
	node := &fakeNode{head: 15}
	pub := &fakePublisher{failAt: 13, err: fmt.Errorf("%w: connection reset", mq.ErrUnavailable)}
	s := newTestScanner(t, st, node, pub, fastOptions(10))

	if _, err := s.tick(context.Background()); !errors.Is(err, mq.ErrUnavailable) {
		t.Fatalf("tick: %v, want ErrUnavailable", err)
	}
	cur, _ := st.cursor()
	if cur.Number != 12 || cur.Hash != "" {
		t.Fatalf("cursor %+v after block 13 failed, want 12 without a hash", cur)
	}

	// The next tick resumes at the failed block: nothing published twice.
	if _, err := s.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := pub.numbers(); !slices.Equal(got, seq(11, 15)) {
		t.Errorf("published %v, want 11..15 once each", got)
	}
	if got := st.saved(); !slices.Equal(got, []uint64{12, 15}) {
		t.Errorf("saved %v, want [12 15]", got)
	}
}

func TestTickFirstBlockFailsSavesNothing(t *testing.T) {
	st := &fakeStore{cur: &store.Cursor{Number: 10}}
	pub := &fakePublisher{failAt: 11, err: fmt.Errorf("%w: nack", mq.ErrRejected)}
	s := newTestScanner(t, st, &fakeNode{head: 15}, pub, fastOptions(10))

	if _, err := s.tick(context.Background()); !errors.Is(err, mq.ErrRejected) {
		t.Fatalf("tick: %v, want ErrRejected", err)
	}
	if len(st.saves) != 0 {
		t.Fatalf("saved %v, want nothing", st.saved())
	}
}

func TestTickProgressSaveFailureReportsBoth(t *testing.T) {
	dbDown := errors.New("db down")
	st := &fakeStore{cur: &store.Cursor{Number: 10}, saveErr: dbDown}
	pub := &fakePublisher{failAt: 13, err: fmt.Errorf("%w: reset", mq.ErrUnavailable)}
	s := newTestScanner(t, st, &fakeNode{head: 15}, pub, fastOptions(10))

	_, err := s.tick(context.Background())
	if !errors.Is(err, mq.ErrUnavailable) || !errors.Is(err, dbDown) {
		t.Fatalf("tick: %v, want both the publish and the save error", err)
	}
}

func TestTickPublishTimeoutIsPerBlock(t *testing.T) {
	// Block 13's confirm never comes. Only that publish times out; the
	// blocks before it are kept.
	st := &fakeStore{cur: &store.Cursor{Number: 10}}
	pub := &fakePublisher{hangAt: 13}
	opts := fastOptions(10)
	opts.PublishTimeout = 20 * time.Millisecond
	s := newTestScanner(t, st, &fakeNode{head: 15}, pub, opts)

	_, err := s.tick(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("tick: %v, want DeadlineExceeded", err)
	}
	if isFatal(err) {
		t.Error("a publish timeout must be retried, not fatal")
	}
	if cur, _ := st.cursor(); cur.Number != 12 {
		t.Fatalf("cursor %d, want 12", cur.Number)
	}
}

func TestTickSavesProgressOnShutdown(t *testing.T) {
	// SIGTERM arrives while block 13 waits for its confirm. The tick stops,
	// and 11..12 are still saved although ctx is already cancelled.
	st := &fakeStore{cur: &store.Cursor{Number: 10}}
	pub := &fakePublisher{hangAt: 13, hanging: make(chan struct{})}
	s := newTestScanner(t, st, &fakeNode{head: 15}, pub, fastOptions(10))

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-pub.hanging
		cancel()
	}()
	if _, err := s.tick(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("tick: %v, want Canceled", err)
	}
	if cur, _ := st.cursor(); cur.Number != 12 {
		t.Fatalf("cursor %d, want 12 saved during shutdown", cur.Number)
	}
	if got := pub.numbers(); !slices.Equal(got, seq(11, 12)) {
		t.Errorf("published %v, want [11 12]: nothing after shutdown", got)
	}
}

// --- Run: retries and stopping ---

func TestRunRetriesTransientErrors(t *testing.T) {
	st := &fakeStore{cur: &store.Cursor{Number: 10}}
	node := &fakeNode{head: 12, errs: []error{
		fmt.Errorf("%w: 502", rpc.ErrTransient),
		fmt.Errorf("%w: 429", rpc.ErrRateLimited),
		errors.New("something unknown"), // unclassified: retried too
	}}
	pub := &fakePublisher{failAt: 11, err: fmt.Errorf("%w: nack", mq.ErrRejected)}
	s := newTestScanner(t, st, node, pub, fastOptions(10))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()

	waitFor(t, func() bool { cur, _ := st.cursor(); return cur.Number == 12 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run after cancel: %v, want nil", err)
	}
	if got := pub.numbers(); !slices.Equal(got, seq(11, 12)) {
		t.Errorf("published %v, want [11 12]", got)
	}
}

func TestRunFollowsTheHead(t *testing.T) {
	st, node, pub := &fakeStore{}, &fakeNode{head: 100}, &fakePublisher{}
	s := newTestScanner(t, st, node, pub, fastOptions(10))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()

	waitFor(t, func() bool { cur, ok := st.cursor(); return ok && cur.Number == 100 })
	node.setHead(125) // more than a batch behind
	waitFor(t, func() bool { cur, _ := st.cursor(); return cur.Number == 125 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := pub.numbers(); !slices.Equal(got, seq(100, 125)) {
		t.Errorf("published %v, want 100..125", got)
	}
}

func TestRunStopsOnFatalErrors(t *testing.T) {
	fk := fmt.Errorf("store: save cursor: chain is not in the chains table: %w", &pgconn.PgError{Code: "23503"})
	tests := []struct {
		name string
		set  func(*fakeStore, *fakeNode, *fakePublisher)
		want error
	}{
		{"broker misconfigured", func(_ *fakeStore, _ *fakeNode, p *fakePublisher) {
			p.failAt, p.err, p.sticky = 11, fmt.Errorf("%w: NOT_FOUND exchange", mq.ErrMisconfigured), true
		}, mq.ErrMisconfigured},
		{"rpc unauthorized", func(_ *fakeStore, n *fakeNode, _ *fakePublisher) {
			n.errs = []error{fmt.Errorf("%w: 401", rpc.ErrUnauthorized)}
		}, rpc.ErrUnauthorized},
		{"rpc unsupported", func(_ *fakeStore, n *fakeNode, _ *fakePublisher) {
			n.errs = []error{fmt.Errorf("%w: -32601", rpc.ErrUnsupported)}
		}, rpc.ErrUnsupported},
		{"rpc quota", func(_ *fakeStore, n *fakeNode, _ *fakePublisher) {
			n.errs = []error{fmt.Errorf("%w: monthly", rpc.ErrQuotaExceeded)}
		}, rpc.ErrQuotaExceeded},
		{"second scanner", func(s *fakeStore, _ *fakeNode, _ *fakePublisher) {
			s.saveErr = fmt.Errorf("%w: at 50", store.ErrCursorRegressed)
		}, store.ErrCursorRegressed},
		{"chain not in chains table", func(s *fakeStore, _ *fakeNode, _ *fakePublisher) {
			s.saveErr = fk
		}, fk},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := &fakeStore{cur: &store.Cursor{Number: 10}}
			node, pub := &fakeNode{head: 12}, &fakePublisher{}
			tt.set(st, node, pub)
			s := newTestScanner(t, st, node, pub, fastOptions(10))

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := s.Run(ctx)
			if !errors.Is(err, tt.want) {
				t.Fatalf("Run: %v, want %v", err, tt.want)
			}
			if ctx.Err() != nil {
				t.Fatal("Run returned only because the test timed out")
			}
		})
	}
}

func TestRunGivesUpWhenAttemptsRunOut(t *testing.T) {
	st := &fakeStore{loadErr: errors.New("connection refused")}
	opts := fastOptions(10)
	opts.Retry.Attempts = 3
	s := newTestScanner(t, st, &fakeNode{head: 5}, &fakePublisher{}, opts)
	if err := s.Run(context.Background()); !errors.Is(err, st.loadErr) {
		t.Fatalf("Run: %v, want the store error after 3 attempts", err)
	}
}

func TestRunStopsDuringBackoff(t *testing.T) {
	st := &fakeStore{loadErr: errors.New("connection refused")}
	opts := fastOptions(10)
	opts.Retry = backoff.Policy{Base: time.Hour, Max: time.Hour}
	s := newTestScanner(t, st, &fakeNode{head: 5}, &fakePublisher{}, opts)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	time.Sleep(20 * time.Millisecond) // first tick failed, now in an hour-long backoff
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept sleeping after cancel")
	}
}

func TestFailuresEscalateToErrorLogs(t *testing.T) {
	logs := &countingHandler{}
	st := &fakeStore{loadErr: errors.New("connection refused")}
	opts := fastOptions(10)
	opts.Logger = slog.New(logs)
	opts.Retry.Attempts = errorAfter + 2 // errorAfter+1 failures are logged, then it gives up
	s := newTestScanner(t, st, &fakeNode{head: 5}, &fakePublisher{}, opts)

	if err := s.Run(context.Background()); err == nil {
		t.Fatal("Run: no error")
	}
	if w, e := logs.count(slog.LevelWarn), logs.count(slog.LevelError); w != errorAfter-1 || e != 2 {
		t.Errorf("%d warnings and %d errors, want %d and 2", w, e, errorAfter-1)
	}
}

// --- invariants under random failures ---

// TestInvariantsUnderRandomFailures runs many ticks while the publisher and
// the store fail at random and the head moves, and checks after every tick:
//   - the saved cursor never moves backwards (the fake store refuses that);
//   - every block from the start up to the saved cursor was confirmed;
//
// and at the end, once failures stop: every block up to the head was
// published, with no gaps.
func TestInvariantsUnderRandomFailures(t *testing.T) {
	for seed := range uint64(20) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 1))
			failing := true
			flaky := func() error {
				if failing && rng.IntN(5) == 0 {
					return fmt.Errorf("%w: random", mq.ErrUnavailable)
				}
				return nil
			}
			// Odd seeds resume from a cursor; even seeds are a first run, which
			// must start at the head of its first tick and keep that start.
			const start = 1000
			st := &fakeStore{flaky: flaky}
			if seed%2 == 1 {
				st.cur = &store.Cursor{Number: start - 1}
			}
			node := &fakeNode{head: start}
			pub := &fakePublisher{flaky: flaky}
			s := newTestScanner(t, st, node, pub, fastOptions(1+rng.IntN(8)))

			head := uint64(start)
			// Blocks below the cursor stay confirmed, so each check only
			// looks at what was published since the last one.
			confirmed := map[uint64]bool{}
			seen, verified := 0, uint64(start-1)
			check := func() {
				t.Helper()
				nums := pub.numbers()
				for _, n := range nums[seen:] {
					confirmed[n] = true
				}
				seen = len(nums)
				cur, _ := st.cursor()
				for n := verified + 1; n <= cur.Number; n++ {
					if !confirmed[n] {
						t.Fatalf("cursor at %d but block %d was never confirmed", cur.Number, n)
					}
				}
				verified = max(verified, cur.Number)
			}
			// The head moves after each tick, so a first run's first tick
			// sees block start, the start the gap check below expects.
			for range 500 {
				_, err := s.tick(context.Background())
				if errors.Is(err, store.ErrCursorRegressed) {
					t.Fatalf("cursor regressed: %v", err)
				}
				check()
				head += uint64(rng.IntN(4))
				node.setHead(head)
			}

			failing = false
			for range 1000 {
				more, err := s.tick(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if !more {
					break
				}
			}
			check()
			if cur, _ := st.cursor(); cur.Number != head {
				t.Fatalf("cursor %d, want the head %d", cur.Number, head)
			}
			got := slices.Compact(slices.Sorted(slices.Values(pub.numbers())))
			if !slices.Equal(got, seq(start, head)) {
				t.Fatalf("published blocks have gaps: %d distinct, want %d", len(got), head-start+1)
			}
		})
	}
}

// --- helpers ---

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(time.Millisecond)
	}
}

// countingHandler counts log records per level.
type countingHandler struct {
	mu     sync.Mutex
	counts map[slog.Level]int
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.counts == nil {
		h.counts = map[slog.Level]int{}
	}
	h.counts[r.Level]++
	return nil
}

func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countingHandler) WithGroup(string) slog.Handler      { return h }

func (h *countingHandler) count(l slog.Level) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[l]
}
