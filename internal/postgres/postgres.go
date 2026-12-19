// Package postgres is the connection plumbing shared by every service that
// uses Postgres: a pool that fails fast on bad config, a transaction runner
// that retries conflicts, and an error classifier for the message handlers.
//
// Queries don't live here. Each service owns its SQL in its own store,
// written against *DB (which embeds the pgx pool).
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/backoff"
)

type Options struct {
	// MaxConns caps the pool. Size it to the service's concurrency (consumer
	// workers + background jobs); Postgres' max_connections is shared by
	// every instance of every service. Zero → pgx default (max(4, NumCPU)).
	MaxConns int32
	// ConnectTimeout bounds establishing one connection. Zero → 5s
	// (pgx's own default is 2 minutes, far too long to notice a dead database).
	ConnectTimeout time.Duration
	// Connect retries the initial ping, for a database that is still starting
	// (docker compose, a pod scheduled before its database). Only transient
	// errors are retried: a wrong password fails at once. Zero → about 30s.
	Connect backoff.Policy
	// TxRetry reruns a whole transaction after a serialization failure or a
	// deadlock. Keep it short: these conflicts clear in milliseconds.
	// Zero → 5 attempts from 10ms.
	TxRetry backoff.Policy
}

var (
	defaultConnectPolicy = backoff.Policy{Base: 500 * time.Millisecond, Max: 5 * time.Second, Attempts: 8, Jitter: 0.5}
	defaultTxPolicy      = backoff.Policy{Base: 10 * time.Millisecond, Max: 200 * time.Millisecond, Attempts: 5, Jitter: 0.5}
)

func (o *Options) setDefaults() {
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 5 * time.Second
	}
	if o.Connect == (backoff.Policy{}) {
		o.Connect = defaultConnectPolicy
	}
	if o.TxRetry == (backoff.Policy{}) {
		o.TxRetry = defaultTxPolicy
	}
}

// DB is a connection pool plus the transaction retry policy. Stores call the
// embedded pool's Exec/Query/QueryRow directly for single statements, and
// InTx for anything that needs a transaction.
type DB struct {
	*pgxpool.Pool
	txRetry backoff.Policy
}

// Connect creates the pool and pings the database, so a wrong DSN or
// password fails at startup rather than on the first message.
func Connect(ctx context.Context, dsn string, opts Options) (*DB, error) {
	opts.setDefaults()
	if err := opts.Connect.Validate(); err != nil {
		return nil, fmt.Errorf("postgres: Connect: %w", err)
	}
	if err := opts.TxRetry.Validate(); err != nil {
		return nil, fmt.Errorf("postgres: TxRetry: %w", err)
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// The error may echo the DSN; pgx redacts the password.
		return nil, fmt.Errorf("postgres: parse DSN: %w", err)
	}
	if opts.MaxConns > 0 {
		cfg.MaxConns = opts.MaxConns
	}
	cfg.ConnConfig.ConnectTimeout = opts.ConnectTimeout

	pool, err := pgxpool.NewWithConfig(ctx, cfg) // lazy: doesn't connect yet
	if err != nil {
		return nil, fmt.Errorf("postgres: create pool: %w", err)
	}
	_, err = backoff.Retry(ctx, opts.Connect, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, pool.Ping(ctx)
	}, IsTransient)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: connect to %s:%d/%s: %w",
			cfg.ConnConfig.Host, cfg.ConnConfig.Port, cfg.ConnConfig.Database, err)
	}
	return &DB{Pool: pool, txRetry: opts.TxRetry}, nil
}

// InTx runs fn in a transaction: commit if it returns nil, roll back if it
// returns an error. On a serialization failure or a deadlock, the whole
// transaction is rolled back and fn runs again from the start, because
// Postgres aborts the transaction on the first error and a single statement
// can't be retried on its own.
//
// fn may therefore run more than once. It must have no effects outside tx:
// publish messages, send pushes and update in-memory state only after InTx
// returns nil.
func (db *DB) InTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	_, err := backoff.Retry(ctx, db.txRetry, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
			return fn(ctx, tx)
		})
	}, isRetryableTx)
	return err
}

// isRetryableTx: conflicts with other transactions, and connection failures
// that happened before anything was sent (so nothing can have been applied).
func isRetryableTx(err error) bool {
	return hasCode(err, codeSerializationFailure, codeDeadlockDetected) || pgconn.SafeToRetry(err)
}
