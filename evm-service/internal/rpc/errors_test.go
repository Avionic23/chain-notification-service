package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/rpc"
)

// jsonRPCError mimics go-ethereum's unexported JSON-RPC error type.
type jsonRPCError struct {
	code int
	msg  string
}

func (e jsonRPCError) Error() string  { return e.msg }
func (e jsonRPCError) ErrorCode() int { return e.code }

var _ rpc.Error = jsonRPCError{}

func TestClassify(t *testing.T) {
	// Shapes as they really arrive: wrapped by net/http and net.
	urlErr := func(err error) error { return &url.Error{Op: "Post", URL: "http://node", Err: err} }
	dialErr := func(errno syscall.Errno) error {
		return urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", errno)})
	}

	tests := []struct {
		name string
		err  error
		want error // nil = permanent
	}{
		{"null result", ethereum.NotFound, ErrNotFound},
		{"attempt timeout", urlErr(context.DeadlineExceeded), ErrTransient},
		{"connection refused", dialErr(syscall.ECONNREFUSED), ErrTransient},
		{"connection reset", dialErr(syscall.ECONNRESET), ErrTransient},
		{"unexpected EOF", urlErr(io.ErrUnexpectedEOF), ErrTransient},
		{"dns not found", &net.DNSError{Err: "no such host", Name: "node", IsNotFound: true}, ErrTransient},
		{"dns timeout", &net.DNSError{Err: "i/o timeout", Name: "node", IsTimeout: true}, ErrTransient},

		{"http 429", rpc.HTTPError{StatusCode: 429, Status: "429 Too Many Requests"}, ErrRateLimited},
		{"http 502", rpc.HTTPError{StatusCode: 502}, ErrTransient},
		{"http 503", rpc.HTTPError{StatusCode: 503}, ErrTransient},
		{"http 500", rpc.HTTPError{StatusCode: 500}, ErrTransient},
		{"http 429 monthly quota", rpc.HTTPError{StatusCode: 429, Body: []byte(`{"error":{"message":"Monthly capacity limit exceeded."}}`)}, ErrQuotaExceeded},
		{"http 402", rpc.HTTPError{StatusCode: 402, Status: "402 Payment Required"}, ErrQuotaExceeded},
		{"http 401 bad key", rpc.HTTPError{StatusCode: 401}, ErrUnauthorized},
		{"http 403 ip not allowed", rpc.HTTPError{StatusCode: 403}, ErrUnauthorized},
		{"http 404 wrong path", rpc.HTTPError{StatusCode: 404}, ErrUnsupported},
		{"http 405", rpc.HTTPError{StatusCode: 405}, ErrUnsupported},
		{"http 400", rpc.HTTPError{StatusCode: 400}, nil},
		{"http 413", rpc.HTTPError{StatusCode: 413}, nil},

		{"limit exceeded code", jsonRPCError{-32005, "limit exceeded"}, ErrRateLimited},
		{"rate limit message", jsonRPCError{-32000, "Your app has exceeded its compute units per second capacity"}, ErrRateLimited},
		{"too many requests", jsonRPCError{-32000, "Too Many Requests"}, ErrRateLimited},
		{"monthly capacity", jsonRPCError{-32000, "Monthly capacity limit exceeded. Upgrade your plan"}, ErrQuotaExceeded},
		{"daily count, says rate limited", jsonRPCError{-32005, "daily request count exceeded, request rate limited"}, ErrQuotaExceeded},
		{"quota", jsonRPCError{-32000, "API key quota exhausted"}, ErrQuotaExceeded},
		{"invalid api key", jsonRPCError{-32000, "Invalid API key"}, ErrUnauthorized},
		{"must be authenticated", jsonRPCError{-32000, "Must be authenticated!"}, ErrUnauthorized},
		{"method not found", jsonRPCError{-32601, "the method eth_foo does not exist/is not available"}, ErrUnsupported},
		{"tag not supported", jsonRPCError{-32000, "'safe' tag not supported on pre-merge network"}, ErrUnsupported},
		{"unknown block tag", jsonRPCError{-32000, "unknown block tag"}, ErrUnsupported},
		{"tag rejected", tagRejectedError{jsonRPCError{-32602, "invalid argument 0: hex string without 0x prefix"}}, ErrUnsupported},
		{"header not found", jsonRPCError{-32000, "header not found"}, ErrNotFound},
		{"unknown block", jsonRPCError{-32000, "unknown block"}, ErrNotFound},
		{"safe block not found", jsonRPCError{-32000, "safe block not found"}, ErrNotFound},
		{"internal error", jsonRPCError{-32603, "internal error"}, ErrTransient},
		{"request timed out", jsonRPCError{-32000, "request timed out"}, ErrTransient},
		{"wrapped rpc error", fmt.Errorf("call: %w", jsonRPCError{-32005, "x"}), ErrRateLimited},

		{"invalid params", jsonRPCError{-32602, "invalid argument 0"}, nil},
		{"other -32000", jsonRPCError{-32000, "execution reverted"}, nil},
		{"decode error", errors.New("json: cannot unmarshal string into Go value of type hexutil.Uint64"), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classify(context.Background(), "eth_test", tt.err)
			// By text: rpc.HTTPError holds a []byte, so errors.Is can't compare it.
			if !strings.HasSuffix(got.Error(), tt.err.Error()) {
				t.Errorf("original error lost: %v", got)
			}
			for _, s := range allKinds {
				if errors.Is(got, s) != (s == tt.want) {
					t.Errorf("errors.Is(%v, %v) = %v, want %v", got, s, !(s == tt.want), s == tt.want)
				}
			}
			want := tt.want == ErrNotFound || tt.want == ErrTransient || tt.want == ErrRateLimited
			if isRetryable(got) != want {
				t.Errorf("isRetryable = %v, want %v", !want, want)
			}
		})
	}
}

var allKinds = []error{ErrNotFound, ErrTransient, ErrRateLimited, ErrUnauthorized, ErrUnsupported, ErrQuotaExceeded}

func TestClassifyCallerContextDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Even a normally transient error is final once the caller has stopped.
	for _, err := range []error{context.Canceled, context.DeadlineExceeded, rpc.HTTPError{StatusCode: 503}} {
		got := classify(ctx, "eth_test", err)
		if isRetryable(got) {
			t.Errorf("classify(%v) with done ctx is retryable", err)
		}
		for _, s := range allKinds {
			if errors.Is(got, s) {
				t.Errorf("classify(%v) with done ctx is %v, want unclassified", err, s)
			}
		}
	}
}

func TestClassifyNil(t *testing.T) {
	if err := classify(context.Background(), "eth_test", nil); err != nil {
		t.Fatalf("classify(nil) = %v", err)
	}
}

func TestClassifyMessageNamesOp(t *testing.T) {
	err := classify(context.Background(), "eth_blockNumber", rpc.HTTPError{StatusCode: 503, Status: "503 Service Unavailable"})
	if want := "rpc: transient error: eth_blockNumber: 503 Service Unavailable"; err.Error() != want {
		t.Fatalf("got %q, want %q", err, want)
	}
}
