// Package scanner follows the head of one EVM chain and publishes a block
// event for every new block number. It doesn't read blocks itself: the block
// service fetches and decodes them.
//
// Each tick it reads the head at the configured tag, publishes the blocks
// after its cursor (at most BatchSize), and only then saves the cursor. A
// crash between the two republishes those blocks on restart; consumers are
// idempotent, so a duplicate is harmless while a gap would lose transfers.
//
// One scanner per chain: a second one would publish everything twice, and
// the store refuses to move a cursor backwards (store.ErrCursorRegressed).
package scanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ethereum/go-ethereum/core/types"

	"notification-service/evm-service/internal/rpc"
	"notification-service/evm-service/internal/scanner/store"
	"notification-service/internal/backoff"
	"notification-service/internal/chain"
	"notification-service/internal/events"
	"notification-service/internal/postgres"
	mq "notification-service/message-queue"
)

// cursorStore is the part of store.Store the scanner uses.
type cursorStore interface {
	Cursor(ctx context.Context, chain string) (c store.Cursor, ok bool, err error)
	SaveCursor(ctx context.Context, chain string, c store.Cursor) error
}

// headSource is the part of rpc.Client the scanner uses.
type headSource interface {
	HeaderByTag(ctx context.Context, tag rpc.Tag) (*types.Header, error)
}

type Options struct {
	// Tag is the head the scanner follows. Latest is fastest but can be
	// reorged; Finalized never is, but lags ~13 minutes on Ethereum.
	// Zero → rpc.Latest.
	Tag rpc.Tag
	// PollInterval is the wait between ticks once caught up. About the
	// chain's block time; polling faster only costs RPC calls. Zero → 2s.
	PollInterval time.Duration
	// BatchSize caps the blocks published per tick, so a scanner far behind
	// (after downtime) saves its progress regularly. Zero → 100.
	BatchSize int
	// StoreTimeout bounds each cursor load and save. Zero → 5s.
	StoreTimeout time.Duration
	// PublishTimeout bounds each block's publish, confirm included. Per
	// block, not per batch: a slow broker fails one publish instead of
	// eating a whole batch's budget, and the bound doesn't grow with
	// BatchSize. Zero → 10s.
	//
	// The head needs no timeout of its own: the RPC client bounds each
	// attempt and retries only a few times.
	PublishTimeout time.Duration
	// Retry paces the ticks after a failure. Attempts 0 retries until the
	// error is fatal or ctx ends. Zero → defaultPolicy.
	Retry  backoff.Policy
	Logger *slog.Logger
}

// 2s, 4s, 8s, ... up to a minute between failed ticks, never giving up:
// a node, broker or database outage is waited out.
var defaultPolicy = backoff.Policy{Base: 2 * time.Second, Max: time.Minute, Attempts: 0, Jitter: 0.5}

// errorAfter is the failure count from which a failed tick is logged as an
// error instead of a warning: a blip is normal, half a minute of it is not.
const errorAfter = 5

func (o *Options) setDefaults() {
	if o.Tag == "" {
		o.Tag = rpc.Latest
	}
	if o.PollInterval <= 0 {
		o.PollInterval = 2 * time.Second
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 100
	}
	if o.StoreTimeout <= 0 {
		o.StoreTimeout = 5 * time.Second
	}
	if o.PublishTimeout <= 0 {
		o.PublishTimeout = 10 * time.Second
	}
	if o.Retry == (backoff.Policy{}) {
		o.Retry = defaultPolicy
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
}

type Scanner struct {
	store  cursorStore
	client headSource
	pub    mq.Publisher
	chain  string // CAIP-2, e.g. "eip155:1"
	key    string // routing key of the chain's block events
	opts   Options
	log    *slog.Logger

	ahead bool // the cursor was past the head on the last tick (logged once)

	// The block a first run (no cursor yet) starts at, chosen once: until a
	// cursor is saved, every tick starts there, not at the head of the
	// moment, so blocks mined while the first publishes fail aren't skipped.
	start    uint64
	hasStart bool
}

// New creates a scanner for chain (CAIP-2, e.g. "eip155:1"). key is the
// routing key its block events are published with; it is broker-specific,
// so main gets it from the adapter (rabbitmq.RoutingKey(chain)).
func New(st cursorStore, client headSource, pub mq.Publisher, chainID, key string, opts Options) (*Scanner, error) {
	if !chain.IsEVM(chainID) {
		return nil, fmt.Errorf("scanner: %q is not an EVM (eip155) chain id", chainID)
	}
	if key == "" {
		return nil, errors.New("scanner: empty routing key")
	}
	opts.setDefaults()
	if _, err := rpc.ParseTag(string(opts.Tag)); err != nil {
		return nil, fmt.Errorf("scanner: %w", err)
	}
	if err := opts.Retry.Validate(); err != nil {
		return nil, fmt.Errorf("scanner: Retry: %w", err)
	}
	return &Scanner{
		store:  st,
		client: client,
		pub:    pub,
		chain:  chainID,
		key:    key,
		opts:   opts,
		log:    opts.Logger.With("chain", chainID),
	}, nil
}

// Run scans until ctx is cancelled, then returns nil. Failed ticks are
// retried with backoff; Run returns an error only for a fatal one (see
// isFatal), or when a policy with Attempts runs out. Not safe to call twice
// at the same time.
func (s *Scanner) Run(ctx context.Context) error {
	s.log.Info("scanner started", "tag", s.opts.Tag, "batch_size", s.opts.BatchSize, "poll_interval", s.opts.PollInterval)
	b := backoff.New(s.opts.Retry)
	failures := 0
	for {
		more, err := s.tick(ctx)
		if ctx.Err() != nil {
			s.log.Info("scanner stopped")
			return nil
		}

		var wait time.Duration
		switch {
		case err == nil:
			if failures > 0 {
				s.log.Info("scanner recovered", "failures", failures)
			}
			failures = 0
			b.Reset()
			if more {
				continue // behind by more than a batch: no pause
			}
			wait = s.opts.PollInterval
		case isFatal(err):
			return fmt.Errorf("scanner %s: %w", s.chain, err)
		default:
			failures++
			d, ok := b.Next()
			if !ok {
				return fmt.Errorf("scanner %s: giving up after %d failed ticks: %w", s.chain, failures, err)
			}
			level := slog.LevelWarn
			if failures >= errorAfter {
				level = slog.LevelError
			}
			s.log.Log(ctx, level, "scan failed, retrying", "err", err, "failures", failures, "retry_in", d)
			wait = d
		}
		if backoff.Sleep(ctx, wait) != nil {
			s.log.Info("scanner stopped")
			return nil
		}
	}
}

// tick publishes the next batch of blocks up to the head and then moves the
// cursor to the last one. more reports that the head is still further away.
//
// If a publish fails (or ctx is cancelled) partway, the blocks published so
// far are still saved, so the next tick resumes at the failed block instead
// of republishing the whole batch. Without that, a broker slow enough to fail
// every batch somewhere would make the scanner republish the same blocks
// forever without moving.
func (s *Scanner) tick(ctx context.Context) (more bool, err error) {
	head, err := s.client.HeaderByTag(ctx, s.opts.Tag)
	if err != nil {
		return false, fmt.Errorf("get %s head: %w", s.opts.Tag, err)
	}
	if !head.Number.IsUint64() {
		return false, fmt.Errorf("%s head %s is not a uint64", s.opts.Tag, head.Number)
	}
	headNum := head.Number.Uint64()

	cur, ok, err := s.loadCursor(ctx)
	if err != nil {
		return false, err
	}
	var from uint64
	switch {
	case ok:
		if cur.Number >= headNum {
			s.noteAhead(cur.Number, headNum)
			return false, nil
		}
		from = cur.Number + 1
	case s.hasStart:
		// A first run whose first publishes failed: keep its start, or the
		// blocks mined since would be skipped.
		if s.start > headNum {
			return false, nil // a lagging node behind our start: wait for it
		}
		from = s.start
	default:
		// First run: start at the head. History before it is a backfill's
		// job, not the scanner's (it would flood users with old transfers).
		s.start, s.hasStart = headNum, true
		from = headNum
		s.log.Info("no cursor yet, starting at the head", "block", headNum)
	}
	if s.ahead {
		s.log.Info("head passed the cursor again, resuming", "cursor", cur.Number, "head", headNum)
		s.ahead = false
	}

	to := min(headNum, from+uint64(s.opts.BatchSize)-1)
	for n := from; n <= to; n++ {
		if err := s.publish(ctx, n); err != nil {
			if n > from {
				// The failed block is below the head, so its hash is unknown.
				if serr := s.saveCursor(ctx, store.Cursor{Number: n - 1}); serr != nil {
					s.log.Warn("could not save progress; the batch will be republished",
						"cursor", n-1, "err", serr)
					return false, errors.Join(err, serr)
				}
				s.log.Debug("saved progress before the failed block", "from", from, "to", n-1)
			}
			return false, err
		}
	}

	next := store.Cursor{Number: to}
	if to == headNum {
		// Only the head's hash is known without another call. Header.Hash
		// recomputes it from the fields, which matches on Ethereum and the
		// OP stack but not on every EVM chain; it's informational here.
		next.Hash = head.Hash().Hex()
	}
	if err := s.saveCursor(ctx, next); err != nil {
		return false, err
	}
	s.log.Debug("published blocks", "from", from, "to", to, "head", headNum)
	return to < headNum, nil
}

func (s *Scanner) loadCursor(ctx context.Context) (store.Cursor, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.opts.StoreTimeout)
	defer cancel()
	return s.store.Cursor(ctx, s.chain)
}

// saveCursor saves c even when ctx is already cancelled: the blocks up to c
// are published, and recording that is what keeps a restart from publishing
// them again. Shutdown waits for it at most StoreTimeout.
func (s *Scanner) saveCursor(ctx context.Context, c store.Cursor) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.opts.StoreTimeout)
	defer cancel()
	return s.store.SaveCursor(ctx, s.chain, c)
}

// noteAhead handles a cursor at or past the head: nothing to publish yet.
// Being ahead happens when the node behind the endpoint is lagging, or the
// tag was changed to a later one (latest → finalized); it's logged once and
// waited out rather than treated as an error.
func (s *Scanner) noteAhead(cursor, head uint64) {
	if cursor == head || s.ahead {
		return
	}
	s.ahead = true
	s.log.Warn("cursor is ahead of the head, waiting for the chain to catch up",
		"cursor", cursor, "head", head, "tag", s.opts.Tag)
}

func (s *Scanner) publish(ctx context.Context, n uint64) error {
	ev := events.BlockEvent{V: events.BlockVersion, Chain: s.chain, Number: n, Reason: events.BlockNew}
	if err := ev.Validate(); err != nil {
		return fmt.Errorf("block %d: %w", n, err)
	}
	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("encode block %d: %w", n, err)
	}
	ctx, cancel := context.WithTimeout(ctx, s.opts.PublishTimeout)
	defer cancel()
	err = s.pub.Publish(ctx, mq.Message{
		Key:  s.key,
		Type: events.BlockType,
		// Deterministic: a republished block has the same id, so logs and
		// consumers can tell it's a duplicate.
		ID:   fmt.Sprintf("%s/%d/%s", s.chain, n, events.BlockNew),
		Body: body,
	})
	if err != nil {
		return fmt.Errorf("publish block %d: %w", n, err)
	}
	return nil
}

// isFatal reports errors that retrying can't fix: configuration (credentials,
// endpoint, a missing exchange or chain row), a second scanner on the chain,
// or a bug. The process should stop so someone notices and fixes it.
// Everything else (outages, timeouts, rate limits, unknown errors) is retried.
func isFatal(err error) bool {
	return errors.Is(err, mq.ErrMisconfigured) ||
		errors.Is(err, rpc.ErrUnauthorized) ||
		errors.Is(err, rpc.ErrUnsupported) ||
		errors.Is(err, rpc.ErrQuotaExceeded) || // lasts days; a crash loop makes it visible
		errors.Is(err, store.ErrCursorRegressed) ||
		postgres.IsForeignKeyViolation(err) || // the chain isn't in the chains table
		errors.Is(err, events.ErrInvalid)
}
