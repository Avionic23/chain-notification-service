package main

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"notification-service/evm-service/internal/rpc"
	"notification-service/evm-service/internal/scanner"
	"notification-service/internal/chain"
)

// config is everything the scanner reads from its environment. The URLs
// contain credentials: never log them.
type config struct {
	Chain       string // CHAIN, CAIP-2: "eip155:1"
	RPCURL      string // RPC_URL
	PostgresURL string // POSTGRES_URL
	AMQPURL     string // AMQP_URL

	// SCANNER_TAG, SCANNER_POLL_INTERVAL, SCANNER_BATCH_SIZE. Unset values
	// stay zero and get the scanner's defaults. Logger is set by main.
	Scanner scanner.Options

	LogLevel  slog.Level // LOG_LEVEL: debug, info (default), warn, error
	LogFormat string     // LOG_FORMAT: json (default) or text
}

// loadConfig reads the configuration through getenv (os.Getenv in main, a
// map in tests). It reports every problem at once, so a broken deployment
// is fixed in one round instead of one variable per restart.
func loadConfig(getenv func(string) string) (config, error) {
	var (
		cfg  config
		errs []error
	)
	required := func(name string) string {
		v := strings.TrimSpace(getenv(name))
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is required", name))
		}
		return v
	}

	cfg.Chain = required("CHAIN")
	if cfg.Chain != "" && !chain.IsEVM(cfg.Chain) {
		errs = append(errs, fmt.Errorf("CHAIN: %q is not an EVM chain id (eip155:<id>)", cfg.Chain))
	}
	cfg.RPCURL = required("RPC_URL")
	cfg.PostgresURL = required("POSTGRES_URL")
	cfg.AMQPURL = required("AMQP_URL")

	if v := getenv("SCANNER_TAG"); v != "" {
		tag, err := rpc.ParseTag(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("SCANNER_TAG: %w", err))
		}
		cfg.Scanner.Tag = tag
	}
	if v := getenv("SCANNER_POLL_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("SCANNER_POLL_INTERVAL: %q is not a positive duration (e.g. 2s)", v))
		}
		cfg.Scanner.PollInterval = d
	}
	if v := getenv("SCANNER_BATCH_SIZE"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("SCANNER_BATCH_SIZE: %q is not a positive integer", v))
		}
		cfg.Scanner.BatchSize = n
	}

	if v := getenv("LOG_LEVEL"); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("LOG_LEVEL: %q is not debug, info, warn or error", v))
		}
	}
	cfg.LogFormat = "json"
	if v := getenv("LOG_FORMAT"); v != "" {
		if v != "json" && v != "text" {
			errs = append(errs, fmt.Errorf("LOG_FORMAT: %q is not json or text", v))
		}
		cfg.LogFormat = v
	}

	if err := errors.Join(errs...); err != nil {
		return config{}, fmt.Errorf("invalid configuration:\n%w", err)
	}
	return cfg, nil
}
