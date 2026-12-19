-- Users (anonymous app installations), supported chains, notification channels,
-- watched wallets and push/notification endpoints.
--
-- Owner: API (registration, wallet sync, token registration).
-- Readers: ingestion services (user_wallets), notification service, dispatcher.
--
-- Chains are identified by CAIP-2 ids: "<namespace>:<reference>", e.g.
--   eip155:1                                   Ethereum mainnet
--   eip155:8453                                Base
--   solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp    Solana mainnet
--   bip122:000000000019d6689c085ae165831e93    Bitcoin mainnet
--
-- Addresses are stored in each chain family's canonical form:
--   eip155 → lowercase 0x-hex (enforced below); other families → as the chain
--   defines them (base58/bech32 are case-sensitive, so never lowercase them).
-- Ingestion services and the API normalise before writing.

-- +goose Up

-- One row per app installation. There is no login: the app authenticates with
-- an installation secret, and only its hash is stored here.
CREATE TABLE users (
    id           BIGSERIAL   PRIMARY KEY,
    secret_hash  BYTEA       NOT NULL,
    platform     TEXT        NOT NULL CHECK (platform IN ('ios', 'android')),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- For the cleanup job: stale installations.
CREATE INDEX users_last_seen_at_idx ON users (last_seen_at);

CREATE TRIGGER users_touch_updated_at
    BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();


-- Supported chains. Referenced by every chain column, so a typo'd or unsupported
-- chain id cannot be stored. Also holds what rendering needs (native asset).
CREATE TABLE chains (
    id              TEXT        PRIMARY KEY CHECK (id ~ '^[-a-z0-9]{3,8}:[-_a-zA-Z0-9]{1,32}$'), -- CAIP-2
    name            TEXT        NOT NULL,
    native_symbol   TEXT        NOT NULL,
    native_decimals SMALLINT    NOT NULL CHECK (native_decimals BETWEEN 0 AND 36),
    enabled         BOOLEAN     NOT NULL DEFAULT false,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO chains (id, name, native_symbol, native_decimals, enabled) VALUES
    ('eip155:1', 'Ethereum', 'ETH', 18, true);


-- Channel types. "enabled" is the operational kill switch:
-- the notification service creates no deliveries for disabled channels and the
-- dispatcher pauses claiming.
CREATE TABLE channels (
    code       TEXT        PRIMARY KEY,
    enabled    BOOLEAN     NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO channels (code, enabled) VALUES
    ('apns', true),
    ('fcm',  true);


-- Watched wallet addresses. The same address can be watched by many users.
-- Soft-deleted via deleted_at so the ingestion services' incremental sync
-- (by updated_at) also sees removals.
CREATE TABLE user_wallets (
    id         BIGSERIAL   PRIMARY KEY,
    user_id    BIGINT      NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    chain      TEXT        NOT NULL REFERENCES chains (id),
    address    TEXT        NOT NULL,
    label      TEXT,
    min_value  NUMERIC(78),          -- ignore smaller transfers (raw units); NULL = no filter
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted_at TIMESTAMPTZ,
    -- any chain: non-empty, bounded, no whitespace
    CHECK (address ~ '^\S{1,128}$'),
    -- EVM: lowercase 0x-hex only, so string comparison always matches
    CHECK (chain NOT LIKE 'eip155:%' OR address ~ '^0x[0-9a-f]{40}$')
);

-- One active row per (chain, address, user). Its (chain, address) prefix
-- also serves the notification service's "who watches this address" lookup.
CREATE UNIQUE INDEX user_wallets_active_uniq
    ON user_wallets (chain, address, user_id)
    WHERE deleted_at IS NULL;

CREATE INDEX user_wallets_user_id_idx ON user_wallets (user_id);

-- Ingestion services' incremental sync: WHERE chain = $1 AND updated_at > $last_sync
-- (includes deletions).
CREATE INDEX user_wallets_chain_updated_at_idx ON user_wallets (chain, updated_at);

CREATE TRIGGER user_wallets_touch_updated_at
    BEFORE UPDATE ON user_wallets
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();


-- Where notifications physically go: push token, email address, chat id.
CREATE TABLE user_subscriptions (
    id              BIGSERIAL   PRIMARY KEY,
    user_id         BIGINT      NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    channel         TEXT        NOT NULL REFERENCES channels (code),
    target          TEXT        NOT NULL,
    active          BOOLEAN     NOT NULL DEFAULT true,
    disabled_reason TEXT,        -- 'unregistered', 'user_disabled', ...
    last_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (channel, target)     -- a token belongs to one installation at a time
);

-- An installation has exactly one push token per push channel; a new token
-- replaces the old one (upsert on this index).
CREATE UNIQUE INDEX user_subscriptions_one_push_uniq
    ON user_subscriptions (user_id, channel)
    WHERE channel IN ('apns', 'fcm');

CREATE INDEX user_subscriptions_user_id_active_idx
    ON user_subscriptions (user_id)
    WHERE active;

CREATE TRIGGER user_subscriptions_touch_updated_at
    BEFORE UPDATE ON user_subscriptions
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

-- +goose Down
DROP TABLE IF EXISTS user_subscriptions;
DROP TABLE IF EXISTS user_wallets;
DROP TABLE IF EXISTS channels;
DROP TABLE IF EXISTS chains;
DROP TABLE IF EXISTS users;
