package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"notification-service/internal/backoff"
)

// fakeNode is a JSON-RPC endpoint whose answers the test chooses, so the
// errors go-ethereum really produces (rpc.HTTPError, its JSON-RPC error type)
// go through the client and the classification.
type fakeNode struct {
	url      string
	requests atomic.Int32
}

// reply answers one request: a non-2xx status sends body as is; status 200
// sends a JSON-RPC response with result (if errCode == 0) or an error object.
type reply struct {
	status  int
	body    string
	result  any
	errCode int
	errMsg  string
}

func newFakeNode(t *testing.T, answer func(method string, params []json.RawMessage) reply) *fakeNode {
	t.Helper()
	n := &fakeNode{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.requests.Add(1)
		var req struct {
			ID     json.RawMessage   `json:"id"`
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rep := answer(req.Method, req.Params)
		if rep.status != 0 && rep.status != http.StatusOK {
			w.WriteHeader(rep.status)
			fmt.Fprint(w, rep.body)
			return
		}
		resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
		if rep.errCode != 0 {
			resp["error"] = map[string]any{"code": rep.errCode, "message": rep.errMsg}
		} else {
			resp["result"] = rep.result
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(srv.Close)
	n.url = srv.URL
	return n
}

// anvilChainID answers eth_chainId like anvil: 31337.
func anvilChainID(method string) (reply, bool) {
	if method == "eth_chainId" {
		return reply{result: "0x7a69"}, true
	}
	return reply{}, false
}

// fastOptions retries 3 times without real waiting.
var fastOptions = Options{Retry: backoff.Policy{Base: time.Millisecond, Max: time.Millisecond, Attempts: 3}, Timeout: 5 * time.Second}

func TestNewClassifiesEndpointErrors(t *testing.T) {
	tests := []struct {
		name     string
		reply    reply
		want     error
		requests int32 // 1 = not retried
	}{
		{"wrong api key", reply{status: 401, body: "invalid api key"}, ErrUnauthorized, 1},
		{"ip not allowed", reply{status: 403, body: "forbidden"}, ErrUnauthorized, 1},
		{"wrong path", reply{status: 404, body: "404 page not found"}, ErrUnsupported, 1},
		{"monthly quota", reply{status: 429, body: `{"error":{"message":"Monthly capacity limit exceeded."}}`}, ErrQuotaExceeded, 1},
		{"payment required", reply{status: 402, body: "upgrade your plan"}, ErrQuotaExceeded, 1},
		{"method not found", reply{errCode: -32601, errMsg: "the method eth_chainId does not exist/is not available"}, ErrUnsupported, 1},
		{"rate limited", reply{status: 429, body: "too many requests"}, ErrRateLimited, 3},
		{"bad gateway", reply{status: 502, body: "bad gateway"}, ErrTransient, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newFakeNode(t, func(string, []json.RawMessage) reply { return tt.reply })
			_, err := New(context.Background(), node.url, "eip155:31337", fastOptions)
			if !errors.Is(err, tt.want) {
				t.Fatalf("New: %v, want %v", err, tt.want)
			}
			if got := node.requests.Load(); got != tt.requests {
				t.Errorf("requests = %d, want %d", got, tt.requests)
			}
		})
	}
}

func TestHeaderByTagRejectedTagIsUnsupported(t *testing.T) {
	// A node that doesn't know the safe/finalized tags and says so with
	// invalid params, as some non-geth clients do.
	node := newFakeNode(t, func(method string, params []json.RawMessage) reply {
		if r, ok := anvilChainID(method); ok {
			return r
		}
		return reply{errCode: -32602, errMsg: "invalid argument 0: hex string without 0x prefix"}
	})
	c, err := New(context.Background(), node.url, "eip155:31337", fastOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	for _, tag := range []Tag{Safe, Finalized} {
		before := node.requests.Load()
		_, err := c.HeaderByTag(context.Background(), tag)
		if !errors.Is(err, ErrUnsupported) {
			t.Errorf("HeaderByTag(%s): %v, want ErrUnsupported", tag, err)
		}
		if got := node.requests.Load() - before; got != 1 {
			t.Errorf("HeaderByTag(%s): %d requests, want 1 (not retried)", tag, got)
		}
	}

	// The same answer for latest isn't about the tag: permanent, unclassified.
	_, err = c.HeaderByTag(context.Background(), Latest)
	if err == nil {
		t.Fatal("HeaderByTag(latest): no error")
	}
	for _, s := range allKinds {
		if errors.Is(err, s) {
			t.Errorf("HeaderByTag(latest): %v is %v, want unclassified", err, s)
		}
	}
}

func TestHeaderByNumberInvalidParamsIsNotUnsupported(t *testing.T) {
	// tagRejectedError is only for tag requests: invalid params on a number
	// is a bug on our side, not a missing feature of the node.
	node := newFakeNode(t, func(method string, params []json.RawMessage) reply {
		if r, ok := anvilChainID(method); ok {
			return r
		}
		return reply{errCode: -32602, errMsg: "invalid argument 0"}
	})
	c, err := New(context.Background(), node.url, "eip155:31337", fastOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	_, err = c.HeaderByNumber(context.Background(), 1)
	if err == nil || errors.Is(err, ErrUnsupported) || isRetryable(err) {
		t.Fatalf("HeaderByNumber: %v, want a permanent unclassified error", err)
	}
}
