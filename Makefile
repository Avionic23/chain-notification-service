# Local database and migrations.
# Override any variable on the command line or in the environment, e.g.
#   make migrate DB_URL=postgres://user:pass@host:5432/db?sslmode=disable
#   POSTGRES_PORT=5433 make db-up migrate

# Exported so `docker compose` sees the same values as goose.
export POSTGRES_USER     ?= notify
export POSTGRES_PASSWORD ?= notify
export POSTGRES_DB       ?= notify
export POSTGRES_PORT     ?= 5432

export RABBITMQ_USER     ?= notify
export RABBITMQ_PASSWORD ?= notify
export RABBITMQ_PORT     ?= 5672
export RABBITMQ_UI_PORT  ?= 15672

export ANVIL_PORT        ?= 8545
export ANVIL_BLOCK_TIME  ?= 2

DB_URL   ?= postgres://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@localhost:$(POSTGRES_PORT)/$(POSTGRES_DB)?sslmode=disable
AMQP_URL ?= amqp://$(RABBITMQ_USER):$(RABBITMQ_PASSWORD)@localhost:$(RABBITMQ_PORT)/
RPC_URL  ?= http://localhost:$(ANVIL_PORT)
CHAIN    ?= eip155:31337

PSQL := docker compose exec -T postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -v ON_ERROR_STOP=1 -q
CAST := docker compose exec -T anvil cast

MIGRATIONS_DIR := migrations
GOOSE := GOOSE_DRIVER=postgres GOOSE_DBSTRING="$(DB_URL)" GOOSE_MIGRATION_DIR=$(MIGRATIONS_DIR) go tool goose

.DEFAULT_GOAL := help

.PHONY: help up down ps \
        db-up db-down db-reset db-psql \
        mq-up mq-down mq-reset mq-ui mq-logs mq-status \
        chain-up chain-down chain-reset chain-logs chain-head chain-mine chain-reorg \
        seed txgen contracts run-scanner \
        migrate migrate-down migrate-down-to migrate-redo migrate-reset migrate-status migrate-version \
        migration test test-integration

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

## ---- all infrastructure ----

up: ## Start Postgres, RabbitMQ and anvil, wait until healthy, apply migrations, seed dev data
	docker compose up -d --wait
	$(MAKE) migrate seed

down: ## Stop all containers (data is kept in the volumes)
	docker compose down

ps: ## Show container status
	docker compose ps

## ---- database ----

db-up: ## Start Postgres and wait until it is healthy
	docker compose up -d --wait postgres

db-down: ## Stop Postgres (data is kept in the volume)
	docker compose stop postgres

db-reset: ## Destroy Postgres and its data volume, start fresh and apply all migrations
	docker compose rm -s -f postgres
	docker volume rm -f notification-service_pgdata
	$(MAKE) db-up migrate

db-psql: ## Open psql inside the Postgres container
	docker compose exec postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

## ---- rabbitmq ----

mq-up: ## Start RabbitMQ and wait until it is healthy
	docker compose up -d --wait rabbitmq
	@echo "AMQP:  $(AMQP_URL)"
	@echo "UI:    http://localhost:$(RABBITMQ_UI_PORT)  ($(RABBITMQ_USER) / $(RABBITMQ_PASSWORD))"

mq-down: ## Stop RabbitMQ (data is kept in the volume)
	docker compose stop rabbitmq

mq-reset: ## Destroy RabbitMQ and its data volume (all exchanges, queues, messages) and start fresh
	docker compose rm -s -f rabbitmq
	docker volume rm -f notification-service_mqdata
	$(MAKE) mq-up

mq-ui: ## Open the RabbitMQ management UI in the browser
	open http://localhost:$(RABBITMQ_UI_PORT)

mq-logs: ## Follow RabbitMQ logs
	docker compose logs -f rabbitmq

mq-status: ## List exchanges, queues (with message counts) and bindings
	docker compose exec rabbitmq rabbitmqctl list_exchanges name type durable
	docker compose exec rabbitmq rabbitmqctl list_queues name type messages_ready messages_unacknowledged consumers
	docker compose exec rabbitmq rabbitmqctl list_bindings source_name routing_key destination_name

## ---- local chain (anvil) ----

chain-up: ## Start anvil (eip155:31337) and wait until it answers RPC
	docker compose up -d --wait anvil
	@echo "RPC:   $(RPC_URL)  (block time $(ANVIL_BLOCK_TIME)s, 0 = automine)"

chain-down: ## Stop anvil (its chain is in memory and is lost)
	docker compose stop anvil

chain-reset: ## Start a new empty chain and forget the old one in Postgres
	docker compose rm -s -f anvil
	$(PSQL) -v chain=$(CHAIN) -f - < dev/reset-chain.sql
	$(MAKE) chain-up

chain-logs: ## Follow anvil logs (every RPC call and mined block)
	docker compose logs -f anvil

chain-head: ## Print the latest, safe and finalized block numbers
	@for tag in latest safe finalized; do \
		printf '%-10s ' $$tag; $(CAST) block $$tag --field number --rpc-url http://127.0.0.1:8545; \
	done

chain-mine: ## Mine empty blocks at once: make chain-mine N=1000
	$(CAST) rpc anvil_mine $(or $(N),1) --rpc-url http://127.0.0.1:8545 > /dev/null
	@$(MAKE) --no-print-directory chain-head

chain-reorg: ## Replace the last DEPTH blocks with new empty ones: make chain-reorg DEPTH=3
	$(CAST) rpc anvil_reorg --raw '[$(or $(DEPTH),1), []]' --rpc-url http://127.0.0.1:8545 > /dev/null
	@$(MAKE) --no-print-directory chain-head

## ---- dev data and test traffic ----

seed: ## Add the anvil chain and two watched dev wallets (idempotent)
	$(PSQL) -f - < dev/seed.sql

txgen: ## Send test transfers to the watched wallets: make txgen ARGS="-n 50 -interval 200ms"
	go run ./cmd/txgen -rpc $(RPC_URL) $(ARGS)

contracts: ## Recompile cmd/txgen/contracts (needs Docker; runs solc under amd64 emulation on ARM)
	docker run --rm --platform linux/amd64 -v "$(CURDIR)/cmd/txgen/contracts:/src" ethereum/solc:0.8.28 \
		--optimize --bin --abi --overwrite -o /src/build /src/TestTokens.sol

## ---- services ----

run-scanner: ## Scan the anvil chain and publish its blocks (make up first; Ctrl-C stops)
	CHAIN="$(CHAIN)" RPC_URL="$(RPC_URL)" POSTGRES_URL="$(DB_URL)" AMQP_URL="$(AMQP_URL)" \
	LOG_FORMAT=text LOG_LEVEL=$(or $(LOG_LEVEL),debug) \
		go run ./evm-service/cmd/scanner

## ---- migrations ----

migrate: ## Apply all pending migrations
	$(GOOSE) up

migrate-down: ## Roll back the latest migration
	$(GOOSE) down

migrate-down-to: ## Roll back to a version: make migrate-down-to VERSION=2
	@test -n "$(VERSION)" || (echo "usage: make migrate-down-to VERSION=<n>" && exit 1)
	$(GOOSE) down-to $(VERSION)

migrate-redo: ## Roll back and re-apply the latest migration
	$(GOOSE) redo

migrate-reset: ## Roll back ALL migrations (drops every table they created)
	$(GOOSE) reset

migrate-status: ## Show applied and pending migrations
	$(GOOSE) status

migrate-version: ## Print the current schema version
	$(GOOSE) version

migration: ## Create a new SQL migration: make migration NAME=add_priority
	@test -n "$(NAME)" || (echo "usage: make migration NAME=<snake_case_name>" && exit 1)
	$(GOOSE) -s create $(NAME) sql

## ---- tests ----

test: ## Run unit tests
	go test ./...

test-integration: ## Run tests including those against local Postgres/RabbitMQ/anvil (make up first)
	RABBITMQ_TEST_URL="$(AMQP_URL)" POSTGRES_TEST_URL="$(DB_URL)" ANVIL_TEST_URL="$(RPC_URL)" go test -count=1 ./...
