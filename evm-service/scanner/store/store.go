// Package store is the scanner's access to Postgres: its per-chain cursor in
// chain_cursors, and the chains row it checks at startup. The scanner depends
// on a small interface it declares itself; this package is the Postgres
// implementation.
package store

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"

	"notification-service/internal/postgres"
)

// ErrCursorRegressed is returned by SaveCursor when the stored cursor is
// already past the given block. Nothing was written. Either a second scanner
// is running for the same chain, or the chain was reset under the scanner
// (anvil restart); both need a human, not a retry.
var ErrCursorRegressed = errors.New("store: cursor would move backwards")

// Cursor is the scanner's position on one chain: blocks up to and including
// Number were published and confirmed by the broker.
type Cursor struct {
	Number uint64
	// Hash of block Number, if the scanner knew it (it does when the batch
	// ended at the header it fetched). Empty when unknown. Lets a restart
	// notice that the block at the cursor was reorged away.
	Hash string
}

type Store struct {
	db *postgres.DB
}

func New(db *postgres.DB) *Store {
	return &Store{db: db}
}

// Chain is the part of a chains row the scanner checks before it starts.
type Chain struct {
	ID      string
	Name    string
	Enabled bool
}

// Chain returns the chains row of id. ok is false when there is none.
func (s *Store) Chain(ctx context.Context, id string) (c Chain, ok bool, err error) {
	err = s.db.QueryRow(ctx,
		`SELECT id, name, enabled FROM chains WHERE id = $1`,
		id).Scan(&c.ID, &c.Name, &c.Enabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return Chain{}, false, nil
	}
	if err != nil {
		return Chain{}, false, fmt.Errorf("store: load chain %s: %w", id, err)
	}
	return c, true, nil
}

// Cursor returns the chain's cursor. ok is false when the chain has none
// yet (first run), which is not an error.
func (s *Store) Cursor(ctx context.Context, chain string) (c Cursor, ok bool, err error) {
	var (
		n    int64
		hash *string
	)
	err = s.db.QueryRow(ctx,
		`SELECT last_published_block, last_hash FROM chain_cursors WHERE chain = $1`,
		chain).Scan(&n, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return Cursor{}, false, nil
	}
	if err != nil {
		return Cursor{}, false, fmt.Errorf("store: load cursor %s: %w", chain, err)
	}
	c.Number = uint64(n) // CHECK (last_published_block >= 0)
	if hash != nil {
		c.Hash = *hash
	}
	return c, true, nil
}

// SaveCursor moves the chain's cursor forward to c, creating it on the first
// call. Saving the cursor it already has is a no-op, so a retried save is
// harmless. It never moves backwards: if the stored cursor is ahead of c it
// writes nothing and returns ErrCursorRegressed.
func (s *Store) SaveCursor(ctx context.Context, chain string, c Cursor) error {
	if c.Number > math.MaxInt64 {
		return fmt.Errorf("store: save cursor %s: block %d does not fit BIGINT", chain, c.Number)
	}
	var hash *string
	if c.Hash != "" {
		hash = &c.Hash
	}

	// The WHERE on the conflict branch is the guard: a stale or duplicate
	// scanner can't overwrite a newer cursor. RETURNING tells whether a row
	// was written; when not, the current value tells why.
	var written bool
	err := s.db.QueryRow(ctx, `
		INSERT INTO chain_cursors (chain, last_published_block, last_hash)
		VALUES ($1, $2, $3)
		ON CONFLICT (chain) DO UPDATE
		    SET last_published_block = EXCLUDED.last_published_block,
		        last_hash            = EXCLUDED.last_hash
		    WHERE chain_cursors.last_published_block < EXCLUDED.last_published_block
		RETURNING true`,
		chain, int64(c.Number), hash).Scan(&written)
	switch {
	case err == nil:
		return nil
	case !errors.Is(err, pgx.ErrNoRows):
		if postgres.IsForeignKeyViolation(err) {
			return fmt.Errorf("store: save cursor %s: chain is not in the chains table: %w", chain, err)
		}
		return fmt.Errorf("store: save cursor %s to %d: %w", chain, c.Number, err)
	}

	// Not written: the stored cursor is at or past c.
	cur, ok, err := s.Cursor(ctx, chain)
	if err != nil {
		return err
	}
	if !ok {
		// Deleted between the two statements (make chain-reset). Rare enough
		// to report rather than handle; the next save creates it again.
		return fmt.Errorf("store: save cursor %s: row disappeared during save", chain)
	}
	if cur.Number == c.Number {
		return nil // same position: a repeated save
	}
	return fmt.Errorf("%w: %s is at %d, asked to save %d", ErrCursorRegressed, chain, cur.Number, c.Number)
}
