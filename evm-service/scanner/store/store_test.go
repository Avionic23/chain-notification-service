package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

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

// testChain inserts a throwaway chain (chain_cursors.chain references
// chains) and removes it and its cursor when the test ends.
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
		_, _ = db.Exec(ctx, `DELETE FROM chain_cursors WHERE chain = $1`, id)
		_, _ = db.Exec(ctx, `DELETE FROM chains WHERE id = $1`, id)
	})
	return id
}

const hashA = "0x1111111111111111111111111111111111111111111111111111111111111111"

func TestChain(t *testing.T) {
	db := testDB(t)
	s, ctx := New(db), context.Background()

	id := testChain(t, db) // inserted with enabled = false (the column default)
	c, ok, err := s.Chain(ctx, id)
	if err != nil || !ok || c != (Chain{ID: id, Name: "store test", Enabled: false}) {
		t.Fatalf("got %+v, %v, %v", c, ok, err)
	}

	if _, err := db.Exec(ctx, `UPDATE chains SET enabled = true WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if c, _, _ := s.Chain(ctx, id); !c.Enabled {
		t.Fatalf("enabled not read: %+v", c)
	}
}

func TestChainMissingIsNotAnError(t *testing.T) {
	db := testDB(t)
	c, ok, err := New(db).Chain(context.Background(), "eip155:424242424242")
	if err != nil || ok || c != (Chain{}) {
		t.Fatalf("got %+v, %v, %v; want zero, false, nil", c, ok, err)
	}
}

func TestCursorMissingIsNotAnError(t *testing.T) {
	db := testDB(t)
	s := New(db)
	c, ok, err := s.Cursor(context.Background(), testChain(t, db))
	if err != nil || ok || c != (Cursor{}) {
		t.Fatalf("got %+v, %v, %v; want zero, false, nil", c, ok, err)
	}
}

func TestSaveCursorCreatesAndAdvances(t *testing.T) {
	db := testDB(t)
	s, chain, ctx := New(db), testChain(t, db), context.Background()

	if err := s.SaveCursor(ctx, chain, Cursor{Number: 100}); err != nil {
		t.Fatal(err)
	}
	if c, ok, err := s.Cursor(ctx, chain); err != nil || !ok || c != (Cursor{Number: 100}) {
		t.Fatalf("after create: %+v, %v, %v", c, ok, err)
	}

	if err := s.SaveCursor(ctx, chain, Cursor{Number: 150, Hash: hashA}); err != nil {
		t.Fatal(err)
	}
	if c, _, _ := s.Cursor(ctx, chain); c != (Cursor{Number: 150, Hash: hashA}) {
		t.Fatalf("after advance: %+v", c)
	}

	// Advancing without a hash clears it: the old hash belongs to another block.
	if err := s.SaveCursor(ctx, chain, Cursor{Number: 151}); err != nil {
		t.Fatal(err)
	}
	if c, _, _ := s.Cursor(ctx, chain); c != (Cursor{Number: 151}) {
		t.Fatalf("hash not cleared: %+v", c)
	}
}

func TestSaveCursorSamePositionIsNoop(t *testing.T) {
	db := testDB(t)
	s, chain, ctx := New(db), testChain(t, db), context.Background()

	if err := s.SaveCursor(ctx, chain, Cursor{Number: 10, Hash: hashA}); err != nil {
		t.Fatal(err)
	}
	// A retried save, even without the hash, succeeds and changes nothing.
	if err := s.SaveCursor(ctx, chain, Cursor{Number: 10}); err != nil {
		t.Fatalf("repeated save: %v", err)
	}
	if c, _, _ := s.Cursor(ctx, chain); c != (Cursor{Number: 10, Hash: hashA}) {
		t.Fatalf("repeated save changed the row: %+v", c)
	}
}

func TestSaveCursorNeverMovesBackwards(t *testing.T) {
	db := testDB(t)
	s, chain, ctx := New(db), testChain(t, db), context.Background()

	if err := s.SaveCursor(ctx, chain, Cursor{Number: 500}); err != nil {
		t.Fatal(err)
	}
	err := s.SaveCursor(ctx, chain, Cursor{Number: 499})
	if !errors.Is(err, ErrCursorRegressed) {
		t.Fatalf("got %v, want ErrCursorRegressed", err)
	}
	if !strings.Contains(err.Error(), "is at 500, asked to save 499") {
		t.Errorf("error lacks positions: %v", err)
	}
	if postgres.IsTransient(err) {
		t.Error("a regression must not look retryable")
	}
	if c, _, _ := s.Cursor(ctx, chain); c.Number != 500 {
		t.Fatalf("cursor moved to %d", c.Number)
	}
}

func TestSaveCursorUnknownChain(t *testing.T) {
	db := testDB(t)
	err := New(db).SaveCursor(context.Background(), "eip155:424242424242", Cursor{Number: 1})
	if !postgres.IsForeignKeyViolation(err) || !strings.Contains(err.Error(), "not in the chains table") {
		t.Fatalf("got %v, want a foreign key violation naming the chains table", err)
	}
}

func TestSaveCursorRejectsBlockBeyondBigint(t *testing.T) {
	db := testDB(t)
	s, chain := New(db), testChain(t, db)
	if err := s.SaveCursor(context.Background(), chain, Cursor{Number: uint64(math.MaxInt64) + 1}); err == nil {
		t.Fatal("block beyond BIGINT accepted")
	}
}
