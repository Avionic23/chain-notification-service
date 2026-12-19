package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"notification-service/internal/backoff"
)

func TestIsTransient(t *testing.T) {
	pg := func(code string) error { return &pgconn.PgError{Code: code, Message: "x"} }
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"serialization failure", pg("40001"), true},
		{"deadlock", pg("40P01"), true},
		{"admin shutdown", pg("57P01"), true},
		{"starting up", pg("57P03"), true},
		{"too many connections", pg("53300"), true},
		{"connection failure class 08", pg("08006"), true},
		{"statement timeout", pg("57014"), true},
		{"lock timeout", pg("55P03"), true},
		{"wrapped", fmt.Errorf("insert: %w", pg("40P01")), true},
		{"unexpected EOF", io.ErrUnexpectedEOF, true},

		{"unique violation", pg("23505"), false},
		{"check violation", pg("23514"), false},
		{"foreign key violation", pg("23503"), false},
		{"syntax error", pg("42601"), false},
		{"undefined table", pg("42P01"), false},
		{"bad password", pg("28P01"), false},
		{"no rows", pgx.ErrNoRows, false},
		{"canceled", context.Canceled, false},
		{"other", errors.New("boom"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsTransient(tt.err); got != tt.want {
				t.Errorf("IsTransient(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestIsUniqueViolation(t *testing.T) {
	if !IsUniqueViolation(fmt.Errorf("x: %w", &pgconn.PgError{Code: "23505"})) {
		t.Error("23505 not recognised")
	}
	if IsUniqueViolation(&pgconn.PgError{Code: "23514"}) || IsUniqueViolation(errors.New("x")) {
		t.Error("false positive")
	}
}

func TestConnectValidatesOptions(t *testing.T) {
	_, err := Connect(context.Background(), "postgres://u@127.0.0.1:1/db", Options{TxRetry: backoff.Policy{Base: -1}})
	if err == nil {
		t.Fatal("invalid TxRetry accepted")
	}
}

var fastConnect = backoff.Policy{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond, Attempts: 3}

func TestConnectRefusedIsTransientAndBounded(t *testing.T) {
	start := time.Now()
	_, err := Connect(context.Background(), "postgres://u:p@127.0.0.1:1/db?sslmode=disable", Options{Connect: fastConnect})
	if err == nil || !IsTransient(err) {
		t.Fatalf("got %v, want a transient error", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("took %v; the policy should bound it", time.Since(start))
	}
}

// ---- integration: make db-up; POSTGRES_TEST_URL=postgres://notify:notify@localhost:5432/notify?sslmode=disable

func testURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("POSTGRES_TEST_URL")
	if u == "" {
		t.Skip("POSTGRES_TEST_URL not set")
	}
	return u
}

// testDB connects and creates a private schema with one table, dropped at
// the end, so tests never touch the application's tables.
func testDB(t *testing.T) (*DB, string) {
	t.Helper()
	ctx := context.Background()
	db, err := Connect(ctx, testURL(t), Options{Connect: fastConnect})
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("pgtest_%d", rand.Uint32())
	table := schema + ".items"
	if _, err := db.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		db.Close()
	})
	if _, err := db.Exec(ctx, "CREATE TABLE "+table+" (id INT PRIMARY KEY, n INT NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	return db, table
}

func count(t *testing.T, db *DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestConnectWrongPasswordFailsAtOnce(t *testing.T) {
	u, err := url.Parse(testURL(t))
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(u.User.Username(), "wrong-password")
	calls := backoff.Policy{Base: time.Second, Max: time.Second, Attempts: 5}
	start := time.Now()
	_, err = Connect(context.Background(), u.String(), Options{Connect: calls})
	if err == nil || IsTransient(err) {
		t.Fatalf("got %v, want a permanent error", err)
	}
	if time.Since(start) > 900*time.Millisecond {
		t.Errorf("took %v: a wrong password must not be retried", time.Since(start))
	}
}

func TestInTxCommits(t *testing.T) {
	db, table := testDB(t)
	err := db.InTx(context.Background(), func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO "+table+" VALUES (1, 1), (2, 2)")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := count(t, db, table); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}
}

func TestInTxRollsBackAndDoesNotRetryPermanentErrors(t *testing.T) {
	db, table := testDB(t)
	calls := 0
	err := db.InTx(context.Background(), func(ctx context.Context, tx pgx.Tx) error {
		calls++
		if _, err := tx.Exec(ctx, "INSERT INTO "+table+" VALUES (1, 1)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "INSERT INTO "+table+" VALUES (1, 2)") // duplicate key
		return err
	})
	if !IsUniqueViolation(err) {
		t.Fatalf("got %v, want a unique violation", err)
	}
	if calls != 1 {
		t.Errorf("fn ran %d times; permanent errors must not be retried", calls)
	}
	if n := count(t, db, table); n != 0 {
		t.Errorf("rows = %d; the first insert should be rolled back", n)
	}
}

func TestInTxRetriesSerializationFailure(t *testing.T) {
	db, table := testDB(t)
	calls := 0
	err := db.InTx(context.Background(), func(ctx context.Context, tx pgx.Tx) error {
		calls++
		if _, err := tx.Exec(ctx, "INSERT INTO "+table+" VALUES ($1, 0)", calls); err != nil {
			return err
		}
		if calls < 3 {
			return &pgconn.PgError{Code: "40001", Message: "could not serialize access"}
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("got %v after %d calls", err, calls)
	}
	// Only the last attempt's row survives: the failed ones were rolled back.
	var id int
	if err := db.QueryRow(context.Background(), "SELECT id FROM "+table).Scan(&id); err != nil || id != 3 {
		t.Fatalf("got id %d, %v; want only the third attempt's row", id, err)
	}
}

// Two transactions lock the same rows in opposite order. Postgres detects the
// deadlock (after deadlock_timeout, 1s by default) and aborts one of them;
// InTx reruns it and both end up committed.
func TestInTxRetriesRealDeadlock(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for deadlock_timeout")
	}
	db, table := testDB(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, "INSERT INTO "+table+" VALUES (1, 0), (2, 0)"); err != nil {
		t.Fatal(err)
	}

	var (
		calls    atomic.Int32
		bothHold sync.WaitGroup // first attempts each hold their first lock
		wg       sync.WaitGroup
		errs     = make([]error, 2)
	)
	bothHold.Add(2)
	worker := func(i, first, second int) {
		defer wg.Done()
		attempt := 0
		errs[i] = db.InTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
			attempt++
			calls.Add(1)
			if _, err := tx.Exec(ctx, "UPDATE "+table+" SET n = n + 1 WHERE id = $1", first); err != nil {
				return err
			}
			if attempt == 1 {
				bothHold.Done()
				bothHold.Wait()
			}
			_, err := tx.Exec(ctx, "UPDATE "+table+" SET n = n + 1 WHERE id = $1", second)
			return err
		})
	}
	wg.Add(2)
	go worker(0, 1, 2)
	go worker(1, 2, 1)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d: %v", i, err)
		}
	}
	if calls.Load() != 3 {
		t.Errorf("fn ran %d times, want 3 (one deadlock victim rerun)", calls.Load())
	}
	var sum int
	if err := db.QueryRow(ctx, "SELECT sum(n) FROM "+table).Scan(&sum); err != nil || sum != 4 {
		t.Fatalf("sum = %d, %v; want 4 (each worker's two updates applied once)", sum, err)
	}
}

func TestInTxStopsWhenContextCancelled(t *testing.T) {
	db, _ := testDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err := db.InTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		calls++
		return nil
	})
	if err == nil || IsTransient(err) || calls != 0 {
		t.Fatalf("got %v after %d calls; want a non-transient error and no call", err, calls)
	}
}
