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
// Anything else is permanent: a bad request, an unsupported method, a decode
// error, a wrong API key. Retrying those gives the same answer.
//
// They report what happened, not what to do: ErrNotFound means "retry" to the
// block service (the node is lagging) but "reorged away" to a reorg checker.
var (
	// ErrNotFound: the node has no such block (yet). Usually a node behind
	// the load balancer that is a block or two behind the head.
	ErrNotFound = errors.New("rpc: not found")
	// ErrTransient: timeouts, dropped connections, 5xx, node-side internal errors.
	ErrTransient = errors.New("rpc: transient error")
	// ErrRateLimited: HTTP 429 or a provider's "limit exceeded".
	ErrRateLimited = errors.New("rpc: rate limited")
)

// isRetryable reports whether a short client-side retry may succeed.
func isRetryable(err error) bool {
	return errors.Is(err, ErrNotFound) || errors.Is(err, ErrTransient) || errors.Is(err, ErrRateLimited)
}

// JSON-RPC error codes (EIP-1474).
const (
	codeInternal      = -32603
	codeLimitExceeded = -32005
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

func kindOf(err error) error {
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
		case 429:
			return ErrRateLimited
		case 408, 500, 502, 503, 504:
			return ErrTransient
		}
		return nil // 400, 401/403 (bad API key), 404, 413, ...: permanent
	}

	// JSON-RPC error object. Geth reports most problems as -32000 with only
	// a message to go by, and providers word rate limits differently, so the
	// message is matched too. Add new wordings here as they show up in the DLQ.
	if rpcErr, ok := errors.AsType[rpc.Error](err); ok {
		msg := strings.ToLower(rpcErr.Error())
		switch {
		case rpcErr.ErrorCode() == codeLimitExceeded,
			strings.Contains(msg, "rate limit"),
			strings.Contains(msg, "too many requests"),
			strings.Contains(msg, "exceeded") && strings.Contains(msg, "capacity"):
			return ErrRateLimited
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
