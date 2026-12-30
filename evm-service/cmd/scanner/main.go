// Command scanner (evm-scanner) follows the head of one EVM chain and
// publishes a block event per new block to the blocks exchange. Run one per
// chain.
//
// Configuration comes from the environment (see config.go):
//
//	CHAIN                  CAIP-2 chain id, e.g. eip155:1 (required)
//	RPC_URL                node endpoint serving CHAIN (required)
//	POSTGRES_URL           database with the chains and chain_cursors tables (required)
//	AMQP_URL               RabbitMQ (required)
//	SCANNER_TAG            latest (default), safe or finalized
//	SCANNER_POLL_INTERVAL  wait between ticks once caught up, e.g. 12s (default 2s)
//	SCANNER_BATCH_SIZE     blocks published per tick at most (default 100)
//	LOG_LEVEL              debug, info (default), warn, error
//	LOG_FORMAT             json (default) or text
//
// Locally: make up, then make run-scanner.
//
// It exits 0 after SIGINT or SIGTERM, once the blocks in flight are confirmed
// and the cursor is saved; 1 on an error retrying can't fix (bad credentials,
// unknown or disabled chain, a second scanner on the chain); 2 on invalid
// configuration. A second signal exits at once.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"notification-service/evm-service/internal/rpc"
	"notification-service/evm-service/internal/scanner"
	"notification-service/evm-service/internal/scanner/store"
	"notification-service/internal/postgres"
	rabbitmq "notification-service/message-queue/rabbit-mq"
)

// name identifies the process: the RabbitMQ connection name and the AppId of
// its messages, and the "service" attribute of every log line.
const name = "evm-scanner"

func main() {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(2)
	}
	log := newLogger(cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func() {
		// After the first signal, restore the default handling, so a second
		// one kills a shutdown that hangs.
		<-ctx.Done()
		stop()
	}()

	if err := run(ctx, cfg, log); err != nil {
		log.Error("scanner failed", "err", err)
		os.Exit(1)
	}
}

func newLogger(cfg config) *slog.Logger {
	opts := &slog.HandlerOptions{Level: cfg.LogLevel}
	var h slog.Handler = slog.NewJSONHandler(os.Stderr, opts)
	if cfg.LogFormat == "text" {
		h = slog.NewTextHandler(os.Stderr, opts)
	}
	return slog.New(h).With("service", name)
}

// run connects to everything, checks that the chain is known and enabled,
// and scans until ctx is cancelled (nil) or a fatal error. Each connection
// fails fast on bad configuration, so a broken deployment exits at startup
// rather than at the first block.
func run(ctx context.Context, cfg config, log *slog.Logger) error {
	db, err := postgres.Connect(ctx, cfg.PostgresURL, postgres.Options{
		MaxConns: 2, // one query at a time, plus one spare
	})
	if err != nil {
		return err
	}
	defer db.Close()
	st := store.New(db)

	// Before anything else: a chain that isn't in the table would fail only
	// at the first cursor save, after its first batch was already published.
	c, ok, err := st.Chain(ctx, cfg.Chain)
	switch {
	case err != nil:
		return err
	case !ok:
		return fmt.Errorf("chain %s is not in the chains table", cfg.Chain)
	case !c.Enabled:
		return fmt.Errorf("chain %s (%s) is disabled in the chains table", cfg.Chain, c.Name)
	}

	client, err := rpc.New(ctx, cfg.RPCURL, cfg.Chain, rpc.Options{})
	if err != nil {
		return err
	}
	defer client.Close()

	// The publisher declares the topology on every (re)connect, including
	// this chain's block queue, so no block is published before a queue is
	// bound to receive it.
	pub, err := rabbitmq.NewPublisher(rabbitmq.Config{
		URL:      cfg.AMQPURL,
		Name:     name,
		Topology: &rabbitmq.Topology{Chains: []string{cfg.Chain}},
	}, rabbitmq.ExchangeBlocks, rabbitmq.PublisherOptions{})
	if err != nil {
		return err
	}
	defer pub.Close()

	opts := cfg.Scanner
	opts.Logger = log
	sc, err := scanner.New(st, client, pub, cfg.Chain, rabbitmq.RoutingKey(cfg.Chain), opts)
	if err != nil {
		return err
	}
	return sc.Run(ctx)
}
