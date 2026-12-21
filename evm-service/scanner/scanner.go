package scanner

import (
	"context"
	"fmt"
	"log/slog"
	"notification-service/evm-service/internal/rpc"
	"notification-service/evm-service/scanner/store"
	"notification-service/internal/backoff"
	message_queue "notification-service/message-queue"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
)

type Store interface {
	Cursor(ctx context.Context, chain string) (c store.Cursor, ok bool, err error)
	SaveCursor(ctx context.Context, chain string, c store.Cursor) error
}

type Client interface {
	HeaderByTag(ctx context.Context, tag rpc.Tag) (*types.Header, error)
}

type Options struct {
	Retry   backoff.Policy
	Timeout time.Duration
	Logger  *slog.Logger
}

var defaultPolicy = backoff.Policy{Base: 2 * time.Second, Max: 1 * time.Minute, Attempts: 0, Jitter: 0.5}

func (opts *Options) setDefaults() {
	if opts.Timeout <= 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Retry == (backoff.Policy{}) {
		opts.Retry = defaultPolicy
	}
}

type Scanner struct {
	store     Store
	client    Client
	publisher message_queue.Publisher
	opts      Options
}

func NewScanner(store Store, client Client, opts Options, publisher message_queue.Publisher) (*Scanner, error) {
	opts.setDefaults()
	if err := opts.Retry.Validate(); err != nil {
		return nil, fmt.Errorf("scanner: Retry: %w", err)
	}
	return &Scanner{
		store:     store,
		client:    client,
		opts:      opts,
		publisher: publisher,
	}, nil
}
