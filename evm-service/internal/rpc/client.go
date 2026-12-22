// Package rpc is the EVM node client shared by the EVM services. It adds
// what every caller needs on top of ethclient: a per-call timeout, short
// bounded retries for transient failures, and errors classified into a few
// sentinels (see errors.go) so callers decide with errors.Is instead of
// parsing provider messages.
package rpc

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"

	"notification-service/internal/backoff"
	"notification-service/internal/chain"
)

type Options struct {
	// Retry is for short glitches only (a lagging node behind the load
	// balancer, a dropped connection). Long outages are the caller's job,
	// e.g. a message requeue, so keep Attempts small. Zero → defaultPolicy.
	Retry backoff.Policy
	// Timeout bounds one attempt, not the whole retried call. Zero → 10s.
	Timeout time.Duration
}

// About 1.5s of waiting at most: 3 attempts, 200ms then 400ms (±50%).
var defaultPolicy = backoff.Policy{Base: 200 * time.Millisecond, Max: 2 * time.Second, Attempts: 3, Jitter: 0.5}

func (o *Options) setDefaults() {
	if o.Retry == (backoff.Policy{}) {
		o.Retry = defaultPolicy
	}
	if o.Timeout <= 0 {
		o.Timeout = 10 * time.Second
	}
}

type Client struct {
	eth  *ethclient.Client
	opts Options
}

// New dials url and checks that the node serves chainID (CAIP-2, e.g.
// "eip155:1"), so a misconfigured endpoint fails at startup instead of
// feeding another chain's blocks into the pipeline. A wrong API key or URL
// path fails here too, as ErrUnauthorized or ErrUnsupported.
func New(ctx context.Context, url, chainID string, opts Options) (*Client, error) {
	opts.setDefaults()
	if err := opts.Retry.Validate(); err != nil {
		return nil, fmt.Errorf("rpc: Retry: %w", err)
	}
	if !chain.IsEVM(chainID) {
		return nil, fmt.Errorf("rpc: %q is not an EVM (eip155) chain id", chainID)
	}

	dctx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()
	conn, err := rpc.DialContext(dctx, url)
	if err != nil {
		return nil, fmt.Errorf("rpc: dial: %w", err)
	}
	c := &Client{eth: ethclient.NewClient(conn), opts: opts}

	id, err := withRetry(ctx, c, "eth_chainId", c.eth.ChainID)
	if err != nil {
		c.Close()
		return nil, err
	}
	if got := chain.NamespaceEVM + ":" + id.String(); got != chainID {
		c.Close()
		return nil, fmt.Errorf("rpc: node serves %s, want %s", got, chainID)
	}
	return c, nil
}

// Head returns the latest block number.
func (c *Client) Head(ctx context.Context) (uint64, error) {
	return withRetry(ctx, c, "eth_blockNumber", c.eth.BlockNumber)
}

// HeaderByNumber returns the header of block number, without transactions.
// A block the node doesn't have (yet) is ErrNotFound: after the short
// retries for a lagging node, the caller decides what that means.
func (c *Client) HeaderByNumber(ctx context.Context, number uint64) (*types.Header, error) {
	n := new(big.Int).SetUint64(number)
	return withRetry(ctx, c, fmt.Sprintf("eth_getBlockByNumber %d", number), func(ctx context.Context) (*types.Header, error) {
		return c.eth.HeaderByNumber(ctx, n)
	})
}

// Tag names a moving block: the node resolves it to a number at call time.
type Tag string

const (
	// Latest is the newest block. It can still be reorged away.
	Latest Tag = "latest"
	// Safe is unlikely to be reorged: on Ethereum, justified by the beacon
	// chain, a few minutes behind latest.
	Safe Tag = "safe"
	// Finalized can't be reorged without slashing a third of validators:
	// on Ethereum about two epochs (~13 minutes) behind latest.
	Finalized Tag = "finalized"
)

// ParseTag converts configuration text to a Tag.
func ParseTag(s string) (Tag, error) {
	switch t := Tag(s); t {
	case Latest, Safe, Finalized:
		return t, nil
	}
	return "", fmt.Errorf("rpc: unknown block tag %q (want latest, safe or finalized)", s)
}

func (t Tag) blockNumber() (*big.Int, error) {
	var n rpc.BlockNumber
	switch t {
	case Latest:
		n = rpc.LatestBlockNumber
	case Safe:
		n = rpc.SafeBlockNumber
	case Finalized:
		n = rpc.FinalizedBlockNumber
	default:
		return nil, fmt.Errorf("rpc: unknown block tag %q", string(t))
	}
	return big.NewInt(n.Int64()), nil
}

// HeaderByTag returns the header of the block the tag currently points to.
//
// Chains and nodes without proof-of-stake finality (pre-merge chains, some
// L2s) may not know safe/finalized. Geth answers "safe block not found",
// which comes back as ErrNotFound, the same as a node still syncing; nodes
// that reject the tag as an invalid param come back as ErrUnsupported.
// Configure Latest with a confirmation depth for those chains.
func (c *Client) HeaderByTag(ctx context.Context, tag Tag) (*types.Header, error) {
	n, err := tag.blockNumber()
	if err != nil {
		return nil, err
	}
	return withRetry(ctx, c, "eth_getBlockByNumber "+string(tag), func(ctx context.Context) (*types.Header, error) {
		h, err := c.eth.HeaderByNumber(ctx, n)
		if tag != Latest && isInvalidParams(err) {
			return nil, tagRejectedError{err}
		}
		return h, err
	})
}

func (c *Client) Close() { c.eth.Close() }

// withRetry runs one RPC call with the client's per-attempt timeout and retry
// policy, classifying its errors. op names the call in error messages.
func withRetry[T any](ctx context.Context, c *Client, op string, call func(context.Context) (T, error)) (T, error) {
	return backoff.Retry(ctx, c.opts.Retry, func(ctx context.Context) (T, error) {
		actx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
		defer cancel()
		res, err := call(actx)
		return res, classify(ctx, op, err)
	}, isRetryable)
}
