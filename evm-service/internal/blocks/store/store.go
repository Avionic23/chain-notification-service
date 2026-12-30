// Package store is the block service's access to Postgres: the blocks table,
// where it records the header of every block it has processed. The handler
// writes the row last, after the block's transfers are published, so a row
// means "this block is done". The async continuity check reads the rows to
// find gaps and reorgs.
package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"

	"notification-service/internal/postgres"
)

// Block is the header of a processed EVM block. Hashes are 0x-prefixed
// lowercase hex, as common.Hash.Hex() formats them.
type Block struct {
	Number     uint64
	Hash       string
	ParentHash string
	Time       time.Time
}

type Store struct {
	db *postgres.DB
}

func New(db *postgres.DB) *Store {
	return &Store{db: db}
}

// SaveBlock records b as the chain's block at b.Number.
//
// Saving the block that is already stored (same hash) is a no-op, so a
// redelivered message is harmless. A different hash at the same number
// overwrites the row and returns the hash it replaced: the chain reorged
// after we processed that block. In v1 the service only processes final
// blocks, so that should never happen; the caller decides how loudly to
// report it. replaced is empty in every other case.
//
// Only EVM rows: the parent is always number - 1, and none for block 0.
func (s *Store) SaveBlock(ctx context.Context, chain string, b Block) (replaced string, err error) {
	if b.Number > math.MaxInt64 {
		return "", fmt.Errorf("store: save block %s/%d: number does not fit BIGINT", chain, b.Number)
	}
	var parent *int64
	if b.Number > 0 {
		p := int64(b.Number) - 1
		parent = &p
	}

	// The WHERE on the conflict branch makes a repeated save write nothing
	// (no row returned). RETURNING old.hash (Postgres 18) is NULL for an
	// insert and the overwritten hash for an update.
	var old *string
	err = s.db.QueryRow(ctx, `
		INSERT INTO blocks (chain, number, hash, parent_number, parent_hash, block_time)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (chain, number) DO UPDATE
		    SET hash          = EXCLUDED.hash,
		        parent_number = EXCLUDED.parent_number,
		        parent_hash   = EXCLUDED.parent_hash,
		        block_time    = EXCLUDED.block_time,
		        processed_at  = now()
		    WHERE blocks.hash <> EXCLUDED.hash
		RETURNING old.hash`,
		chain, int64(b.Number), b.Hash, parent, b.ParentHash, b.Time).Scan(&old)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return "", nil // already stored with this hash
	case postgres.IsForeignKeyViolation(err):
		return "", fmt.Errorf("store: save block %s/%d: chain is not in the chains table: %w", chain, b.Number, err)
	case err != nil:
		return "", fmt.Errorf("store: save block %s/%d: %w", chain, b.Number, err)
	case old == nil:
		return "", nil // first save
	default:
		return *old, nil
	}
}
