package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/rpc"
)

// Sentinels for the failures callers react to. Errors returned by Client wrap
// one of these (check with errors.Is) plus the original error for the logs.
// Anything else is permanent for this request: invalid params, a decode
// error, a reverted call. Retrying those gives the same answer.
//
// They report what happened, not what to do: ErrNotFound means "retry" to the
// block service (the node is lagging) but "reorged away" to a reorg checker.
//
// Only ErrNotFound, ErrTransient and ErrRateLimited are retried inside the
// client. The others are about the endpoint or the account, not the request:
// every call fails the same way until someone changes the configuration.
var (
	// ErrNotFound: the node has no such block (yet). Usually a node behind
	// the load balancer that is a block or two behind the head.
	ErrNotFound = errors.New("rpc: not found")
	// ErrTransient: timeouts, dropped connections, 5xx, node-side internal errors.
	ErrTransient = errors.New("rpc: transient error")
	// ErrRateLimited: too many requests right now (HTTP 429, a provider's
	// per-second limit). Clears within seconds.
	ErrRateLimited = errors.New("rpc: rate limited")

	// ErrUnauthorized: the endpoint refuses us (HTTP 401/403, a wrong or
	// missing API key, an IP not on the allowlist).
	ErrUnauthorized = errors.New("rpc: unauthorized")
	// ErrUnsupported: the endpoint doesn't serve what we ask for: a wrong URL
	// path (HTTP 404/405), a method it doesn't offer, or a block tag
	// (safe/finalized) the chain or node doesn't know.
	ErrUnsupported = errors.New("rpc: unsupported")
	// ErrQuotaExceeded: the plan's daily or monthly allowance is used up
	// (HTTP 402, "monthly capacity limit exceeded"). Unlike ErrRateLimited it
	// lasts hours or days, until the quota resets or the plan is upgraded.
	ErrQuotaExceeded = errors.New("rpc: quota exceeded")
)

// isRetryable reports whether a short client-side retry may succeed.
func isRetryable(err error) bool {
	return errors.Is(err, ErrNotFound) || errors.Is(err, ErrTransient) || errors.Is(err, ErrRateLimited)
}

// JSON-RPC error codes (EIP-1474).
const (
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternal       = -32603
	codeLimitExceeded  = -32005
)

// classify wraps err in the matching sentinel, keeping the original error.
// Unknown errors are returned unchanged and count as permanent. ctx is the
// caller's context (not the per-attempt one): once it is done, nothing is
// transient, because the caller has stopped waiting.
func classify(ctx context.Context, op string, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	if kind := kindOf(err); kind != nil {
		return fmt.Errorf("%w: %s: %w", kind, op, err)
	}
	return fmt.Errorf("%s: %w", op, err)
}

// tagRejectedError marks an invalid-params answer to a safe/finalized
// request. Only the caller knows the params were a block tag, so it wraps the
// error and kindOf reports ErrUnsupported; the text stays the node's own.
type tagRejectedError struct{ err error }

func (e tagRejectedError) Error() string { return e.err.Error() }
func (e tagRejectedError) Unwrap() error { return e.err }

func kindOf(err error) error {
	if _, ok := errors.AsType[tagRejectedError](err); ok {
		return ErrUnsupported
	}
	if _, ok := errors.AsType[inconsistentError](err); ok {
		return ErrTransient
	}

	// A null result: ethclient turns it into ethereum.NotFound.
	if errors.Is(err, ethereum.NotFound) {
		return ErrNotFound
	}

	// Transport: the request never got a proper answer. DeadlineExceeded here
	// is the per-attempt timeout (classify already handled the caller's).
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return ErrTransient
	}
	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
		return ErrTransient
	}
	// In Kubernetes a Service name can briefly fail to resolve during a rollout.
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && (dnsErr.IsTemporary || dnsErr.IsNotFound) {
		return ErrTransient
	}

	// HTTP status from the node or the provider's gateway.
	if httpErr, ok := errors.AsType[rpc.HTTPError](err); ok {
		switch httpErr.StatusCode {
		case 402:
			return ErrQuotaExceeded
		case 429:
			// Providers use 429 for both the per-second limit and an exhausted
			// monthly quota; only the body tells them apart.
			if quotaWording(strings.ToLower(string(httpErr.Body))) {
				return ErrQuotaExceeded
			}
			return ErrRateLimited
		case 401, 403:
			return ErrUnauthorized
		case 404, 405:
			return ErrUnsupported
		case 408, 500, 502, 503, 504:
			return ErrTransient
		}
		return nil // 400, 413, ...: permanent
	}

	// JSON-RPC error object. Geth reports most problems as -32000 with only
	// a message to go by, and providers word their errors differently, so the
	// message is matched too. Add new wordings here as they show up in the
	// logs or the DLQ. Order matters: "daily request count exceeded, request
	// rate limited" is a quota, not a rate limit.
	if rpcErr, ok := errors.AsType[rpc.Error](err); ok {
		msg := strings.ToLower(rpcErr.Error())
		switch {
		case quotaWording(msg):
			return ErrQuotaExceeded
		case rpcErr.ErrorCode() == codeLimitExceeded,
			strings.Contains(msg, "rate limit"),
			strings.Contains(msg, "too many requests"),
			strings.Contains(msg, "exceeded") && strings.Contains(msg, "capacity"):
			return ErrRateLimited
		case strings.Contains(msg, "unauthorized"),
			strings.Contains(msg, "invalid api key"),
			strings.Contains(msg, "invalid project id"),
			strings.Contains(msg, "must be authenticated"):
			return ErrUnauthorized
		case rpcErr.ErrorCode() == codeMethodNotFound,
			strings.Contains(msg, "not supported"),
			strings.Contains(msg, "unknown block tag"): // before "unknown block" below
			return ErrUnsupported
		case strings.Contains(msg, "header not found"),
			strings.Contains(msg, "unknown block"),
			strings.Contains(msg, "block not found"):
			return ErrNotFound
		case rpcErr.ErrorCode() == codeInternal,
			strings.Contains(msg, "timed out"),
			strings.Contains(msg, "timeout"):
			return ErrTransient
		}
	}
	return nil
}

// quotaWording matches providers' messages for a used-up daily or monthly
// allowance (msg already lower-cased).
func quotaWording(msg string) bool {
	return strings.Contains(msg, "monthly") ||
		strings.Contains(msg, "daily request count") ||
		strings.Contains(msg, "quota")
}

// isInvalidParams reports whether the node rejected the request's params.
func isInvalidParams(err error) bool {
	rpcErr, ok := errors.AsType[rpc.Error](err)
	return ok && rpcErr.ErrorCode() == codeInvalidParams
}
