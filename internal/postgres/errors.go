package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"
)

// SQLSTATE codes this package reacts to.
// https://www.postgresql.org/docs/current/errcodes-appendix.html
const (
	codeSerializationFailure = "40001"
	codeDeadlockDetected     = "40P01"
	codeLockNotAvailable     = "55P03" // lock_timeout / NOWAIT
	codeQueryCanceled        = "57014" // statement_timeout
	codeAdminShutdown        = "57P01" // restart, failover
	codeCrashShutdown        = "57P02"
	codeCannotConnectNow     = "57P03" // starting up or in recovery
	codeTooManyConnections   = "53300"
	classConnection          = "08" // connection_exception and its subcodes
)

// IsTransient reports whether err is likely to go away if the same work is
// tried again later: the database restarting or failing over, a dropped
// connection, too many connections, a conflict that outlived InTx's retries.
// Message handlers map it to mq.Retry; anything else (a constraint
// violation, a bad query, a wrong password) is permanent.
//
// Context cancellation and deadlines are not transient: they mean the caller
// stopped waiting, and the caller decides what that means for its work.
//
// After a transient error during COMMIT the outcome is unknown: the commit
// may or may not have happened. Retrying is only safe because the writes are
// idempotent (ON CONFLICT DO NOTHING, upserts).
func IsTransient(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	// A server error decides on its own, even when wrapped in a
	// pgconn.ConnectError: "password authentication failed" arrives that way
	// and must not be retried.
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return isTransientCode(pgErr.Code)
	}
	if pgconn.SafeToRetry(err) { // pgx knows the request never reached the server
		return true
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return true // refused, unreachable, DNS: the server isn't there (yet)
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
		return true
	}
	return false
}

func isTransientCode(code string) bool {
	if len(code) >= 2 && code[:2] == classConnection {
		return true
	}
	return slices.Contains([]string{
		codeSerializationFailure, codeDeadlockDetected, codeLockNotAvailable,
		codeQueryCanceled, codeAdminShutdown, codeCrashShutdown,
		codeCannotConnectNow, codeTooManyConnections,
	}, code)
}

// hasCode reports whether err carries one of the given SQLSTATE codes.
func hasCode(err error, codes ...string) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && slices.Contains(codes, pgErr.Code)
}

// IsForeignKeyViolation reports a foreign key violation (23503): the row
// refers to something that doesn't exist, e.g. a chain missing from chains.
// Permanent: retrying gives the same answer.
func IsForeignKeyViolation(err error) bool {
	return hasCode(err, "23503")
}

// IsUniqueViolation reports a unique constraint violation (23505). With
// idempotent writes this usually means "already done"; prefer
// ON CONFLICT DO NOTHING so it never surfaces as an error.
func IsUniqueViolation(err error) bool {
	return hasCode(err, "23505")
}
