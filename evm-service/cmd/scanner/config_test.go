package main

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"notification-service/evm-service/internal/rpc"
	"notification-service/evm-service/internal/scanner"
)

// env returns a getenv over a valid minimal environment with overrides
// applied; an override to "" unsets the variable.
func env(overrides map[string]string) func(string) string {
	vars := map[string]string{
		"CHAIN":        "eip155:1",
		"RPC_URL":      "http://node:8545",
		"POSTGRES_URL": "postgres://u:p@db:5432/notify",
		"AMQP_URL":     "amqp://u:p@mq:5672/",
	}
	for k, v := range overrides {
		vars[k] = v
	}
	return func(k string) string { return vars[k] }
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := loadConfig(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	want := config{
		Chain:       "eip155:1",
		RPCURL:      "http://node:8545",
		PostgresURL: "postgres://u:p@db:5432/notify",
		AMQPURL:     "amqp://u:p@mq:5672/",
		LogLevel:    slog.LevelInfo,
		LogFormat:   "json",
	}
	if cfg != want {
		t.Fatalf("got %+v\nwant %+v", cfg, want)
	}
}

func TestLoadConfigOptional(t *testing.T) {
	cfg, err := loadConfig(env(map[string]string{
		"SCANNER_TAG":           "finalized",
		"SCANNER_POLL_INTERVAL": "12s",
		"SCANNER_BATCH_SIZE":    "50",
		"LOG_LEVEL":             "debug",
		"LOG_FORMAT":            "text",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := scanner.Options{Tag: rpc.Finalized, PollInterval: 12 * time.Second, BatchSize: 50}
	if cfg.Scanner != want {
		t.Errorf("Scanner = %+v, want %+v", cfg.Scanner, want)
	}
	if cfg.LogLevel != slog.LevelDebug || cfg.LogFormat != "text" {
		t.Errorf("log = %v/%s", cfg.LogLevel, cfg.LogFormat)
	}
}

func TestLoadConfigReportsEveryProblem(t *testing.T) {
	_, err := loadConfig(env(map[string]string{
		"CHAIN":                 "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp",
		"RPC_URL":               "",
		"POSTGRES_URL":          "  ",
		"SCANNER_TAG":           "pending",
		"SCANNER_POLL_INTERVAL": "2",
		"SCANNER_BATCH_SIZE":    "-1",
		"LOG_LEVEL":             "verbose",
		"LOG_FORMAT":            "xml",
	}))
	if err == nil {
		t.Fatal("invalid configuration accepted")
	}
	for _, want := range []string{
		"CHAIN:", "RPC_URL is required", "POSTGRES_URL is required", "SCANNER_TAG:",
		"SCANNER_POLL_INTERVAL:", "SCANNER_BATCH_SIZE:", "LOG_LEVEL:", "LOG_FORMAT:",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %q:\n%v", want, err)
		}
	}
	if strings.Contains(err.Error(), "AMQP_URL") {
		t.Errorf("valid AMQP_URL reported:\n%v", err)
	}
}

func TestLoadConfigErrorsDoNotLeakURLs(t *testing.T) {
	_, err := loadConfig(env(map[string]string{"CHAIN": "", "SCANNER_BATCH_SIZE": "x"}))
	if err == nil {
		t.Fatal("invalid configuration accepted")
	}
	if strings.Contains(err.Error(), "u:p@") {
		t.Fatalf("error contains credentials:\n%v", err)
	}
}
