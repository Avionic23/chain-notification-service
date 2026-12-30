package store

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"notification-service/internal/postgres"
)

// Runs against the migrated local database:
//   make db-up migrate
//   POSTGRES_TEST_URL=postgres://notify:notify@localhost:5432/notify?sslmode=disable

func testDB(t *testing.T) *postgres.DB {
	t.Helper()
	url := os.Getenv("POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("POSTGRES_TEST_URL not set")
	}
	db, err := postgres.Connect(context.Background(), url, postgres.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

// testChain inserts a throwaway chain (blocks.chain references chains) and
// removes it and its blocks when the test ends.
func testChain(t *testing.T, db *postgres.DB) string {
	t.Helper()
	ctx := context.Background()
	id := fmt.Sprintf("eip155:9%08d", rand.IntN(1e8))
	if _, err := db.Exec(ctx,
		`INSERT INTO chains (id, name, native_symbol, native_decimals) VALUES ($1, 'store test', 'TST', 18)`,
		id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = db.Exec(ctx, `DELETE FROM blocks WHERE chain = $1`, id)
		_, _ = db.Exec(ctx, `DELETE FROM chains WHERE id = $1`, id)
	})
	return id
}

func hash(b byte) string {
	return "0x" + strings.Repeat(fmt.Sprintf("%02x", b), 32)
}

// row is a blocks row as stored.
type row struct {
	Hash, ParentHash string
	ParentNumber     *int64
	Time             time.Time
	ProcessedAt      time.Time
}

func load(t *testing.T, db *postgres.DB, chain string, number uint64) row {
	t.Helper()
	var r row
	if err := db.QueryRow(context.Background(), `
		SELECT hash, parent_hash, parent_number, block_time, processed_at
		FROM blocks WHERE chain = $1 AND number = $2`,
		chain, int64(number)).Scan(&r.Hash, &r.ParentHash, &r.ParentNumber, &r.Time, &r.ProcessedAt); err != nil {
		t.Fatalf("load block %d: %v", number, err)
	}
	return r
}

var blockTime = time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

func TestSaveBlockInserts(t *testing.T) {
	db := testDB(t)
	s, chain, ctx := New(db), testChain(t, db), context.Background()

	replaced, err := s.SaveBlock(ctx, chain, Block{Number: 7, Hash: hash(7), ParentHash: hash(6), Time: blockTime})
	if err != nil || replaced != "" {
		t.Fatalf("got %q, %v; want \"\", nil", replaced, err)
	}
	r := load(t, db, chain, 7)
	if r.Hash != hash(7) || r.ParentHash != hash(6) || r.ParentNumber == nil || *r.ParentNumber != 6 ||
		!r.Time.Equal(blockTime) {
		t.Fatalf("stored %+v", r)
	}
}

func TestSaveBlockGenesisHasNoParentNumber(t *testing.T) {
	db := testDB(t)
	s, chain := New(db), testChain(t, db)

	zero := "0x" + strings.Repeat("0", 64)
	if _, err := s.SaveBlock(context.Background(), chain, Block{Number: 0, Hash: hash(1), ParentHash: zero, Time: blockTime}); err != nil {
		t.Fatal(err)
	}
	if r := load(t, db, chain, 0); r.ParentNumber != nil {
		t.Fatalf("parent_number = %d, want NULL", *r.ParentNumber)
	}
}

func TestSaveBlockSameHashIsNoop(t *testing.T) {
	db := testDB(t)
	s, chain, ctx := New(db), testChain(t, db), context.Background()

	b := Block{Number: 7, Hash: hash(7), ParentHash: hash(6), Time: blockTime}
	if _, err := s.SaveBlock(ctx, chain, b); err != nil {
		t.Fatal(err)
	}
	before := load(t, db, chain, 7)

	// A redelivered message saves the same block again.
	replaced, err := s.SaveBlock(ctx, chain, b)
	if err != nil || replaced != "" {
		t.Fatalf("repeated save: %q, %v; want \"\", nil", replaced, err)
	}
	if after := load(t, db, chain, 7); !after.ProcessedAt.Equal(before.ProcessedAt) {
		t.Fatalf("repeated save rewrote the row: processed_at %v → %v", before.ProcessedAt, after.ProcessedAt)
	}
}

func TestSaveBlockReportsReplacedHash(t *testing.T) {
	db := testDB(t)
	s, chain, ctx := New(db), testChain(t, db), context.Background()

	if _, err := s.SaveBlock(ctx, chain, Block{Number: 7, Hash: hash(7), ParentHash: hash(6), Time: blockTime}); err != nil {
		t.Fatal(err)
	}
	// The chain reorged: block 7 now has another hash and parent.
	later := blockTime.Add(time.Second)
	replaced, err := s.SaveBlock(ctx, chain, Block{Number: 7, Hash: hash(0xa7), ParentHash: hash(0xa6), Time: later})
	if err != nil || replaced != hash(7) {
		t.Fatalf("got %q, %v; want %q, nil", replaced, err, hash(7))
	}
	if r := load(t, db, chain, 7); r.Hash != hash(0xa7) || r.ParentHash != hash(0xa6) || !r.Time.Equal(later) {
		t.Fatalf("row not overwritten: %+v", r)
	}
}

func TestSaveBlockUnknownChain(t *testing.T) {
	db := testDB(t)
	_, err := New(db).SaveBlock(context.Background(), "eip155:424242424242",
		Block{Number: 1, Hash: hash(1), ParentHash: hash(0), Time: blockTime})
	if !postgres.IsForeignKeyViolation(err) || !strings.Contains(err.Error(), "not in the chains table") {
		t.Fatalf("got %v, want a foreign key violation naming the chains table", err)
	}
}

func TestSaveBlockRejectsMalformedHash(t *testing.T) {
	db := testDB(t)
	s, chain := New(db), testChain(t, db)

	// The table's EVM check wants lowercase 0x-hex; a bad hash is a bug, not
	// something a retry fixes.
	_, err := s.SaveBlock(context.Background(), chain,
		Block{Number: 1, Hash: strings.ToUpper(hash(0xab)), ParentHash: hash(0), Time: blockTime})
	if err == nil || postgres.IsTransient(err) {
		t.Fatalf("got %v, want a permanent error", err)
	}
}

func TestSaveBlockRejectsNumberBeyondBigint(t *testing.T) {
	db := testDB(t)
	s, chain := New(db), testChain(t, db)
	_, err := s.SaveBlock(context.Background(), chain,
		Block{Number: uint64(math.MaxInt64) + 1, Hash: hash(1), ParentHash: hash(0), Time: blockTime})
	if err == nil {
		t.Fatal("block beyond BIGINT accepted")
	}
}
