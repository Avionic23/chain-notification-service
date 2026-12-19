-- Per-user transaction history and the delivery queue.
--
-- user_transactions — owner: notification service (insert). Readers: API (history), dispatcher.
-- deliveries        — inserted by the notification service as 'pending';
--                     every state change after that belongs to the dispatcher.
--
-- Core columns are the same for every chain and are what matching, dedup, history
-- and rendering use. Chain-specific data (EVM log index, Solana instruction index,
-- Bitcoin vout, memos, ...) goes into `details` and is only displayed, never filtered.

-- +goose Up

-- One row per (watched wallet, transfer event). UNIQUE (wallet_id, event_id) is
-- the dedup guarantee: a redelivered event inserts nothing and creates no
-- deliveries. A transfer between two wallets of the same user gives two rows
-- (one 'out', one 'in'); 'self' is from = to = the same wallet.
CREATE TABLE user_transactions (
    id           BIGSERIAL   PRIMARY KEY,
    user_id      BIGINT      NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    wallet_id    BIGINT      NOT NULL REFERENCES user_wallets (id) ON DELETE CASCADE,
    -- Deterministic and built only from facts that survive reorgs/redeliveries
    -- (no block hash/number), e.g.
    --   eip155:1:0xabc…:native | eip155:1:0xabc…:log:3 | eip155:1:0xabc…:trace:0.1
    --   solana:5eyk…:<signature>:ix:2.1
    event_id     TEXT        NOT NULL,
    chain        TEXT        NOT NULL REFERENCES chains (id),
    block_number BIGINT      NOT NULL CHECK (block_number >= 0), -- EVM block / Solana slot / Bitcoin height
    block_hash   TEXT        NOT NULL,
    block_time   TIMESTAMPTZ NOT NULL,
    tx_id        TEXT        NOT NULL,   -- tx hash / signature, chain's canonical form
    kind         TEXT        NOT NULL CHECK (kind IN ('native', 'token', 'nft')),
    direction    TEXT        NOT NULL CHECK (direction IN ('in', 'out', 'self')),
    from_addr    TEXT,                   -- NULL when the chain has no single sender (e.g. UTXO inputs)
    to_addr      TEXT        NOT NULL,
    asset        TEXT,                   -- token contract / mint; NULL for native
    token_id     TEXT,                   -- NFT id where the chain has one (EVM uint256 as decimal string)
    value        NUMERIC(78) NOT NULL CHECK (value >= 0), -- raw units (wei, lamports, sats); 1 for ERC-721
    details      JSONB       NOT NULL DEFAULT '{}',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (wallet_id, event_id),
    CHECK ((kind = 'native') = (asset IS NULL)),
    CHECK (event_id LIKE chain || ':%'),
    -- any chain: non-empty, bounded, no whitespace
    CHECK (block_hash ~ '^\S{1,128}$' AND tx_id ~ '^\S{1,128}$'),
    CHECK (to_addr ~ '^\S{1,128}$' AND (from_addr IS NULL OR from_addr ~ '^\S{1,128}$')
           AND (asset IS NULL OR asset ~ '^\S{1,128}$')),
    -- EVM: lowercase 0x-hex everywhere, and every transfer has a sender.
    -- IS NOT NULL is needed: NULL ~ '...' is NULL, and a CHECK that is NULL passes.
    CHECK (chain NOT LIKE 'eip155:%' OR (
               block_hash ~ '^0x[0-9a-f]{64}$'
           AND tx_id      ~ '^0x[0-9a-f]{64}$'
           AND to_addr    ~ '^0x[0-9a-f]{40}$'
           AND from_addr IS NOT NULL
           AND from_addr  ~ '^0x[0-9a-f]{40}$'
           AND (asset IS NULL OR asset ~ '^0x[0-9a-f]{40}$')))
);

-- History screen: newest first per user.
CREATE INDEX user_transactions_user_time_idx ON user_transactions (user_id, block_time DESC);

-- FK index: wallet removal / cascades.
CREATE INDEX user_transactions_wallet_id_idx ON user_transactions (wallet_id);


-- One row per (user transaction, endpoint). Claimed by dispatcher workers with
-- FOR UPDATE SKIP LOCKED and protected afterwards by the lease columns.
CREATE TABLE deliveries (
    id              BIGSERIAL   PRIMARY KEY,
    user_tx_id      BIGINT      NOT NULL REFERENCES user_transactions (id) ON DELETE CASCADE,
    subscription_id BIGINT      NOT NULL REFERENCES user_subscriptions (id) ON DELETE CASCADE,
    channel         TEXT        NOT NULL REFERENCES channels (code), -- copied from the subscription for the claim index
    status          TEXT        NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending', 'sent', 'failed', 'cancelled', 'expired')),
    attempts        INTEGER     NOT NULL DEFAULT 0,   -- incremented at claim time
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_by       TEXT,                             -- lease owner token; NULL = not leased
    locked_until    TIMESTAMPTZ,                      -- lease expiry
    last_error      TEXT,                             -- last provider error
    cancel_reason   TEXT,                             -- why it was not sent: 'wallet_removed', 'unsubscribed', ...
    sent_at         TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_tx_id, subscription_id),
    CHECK ((locked_by IS NULL) = (locked_until IS NULL)),
    CHECK ((status = 'sent') = (sent_at IS NOT NULL))
);

-- The claim query: WHERE status = 'pending' AND channel = $1 AND next_attempt_at <= now()
-- ORDER BY next_attempt_at. Stays small because finished rows leave the index.
CREATE INDEX deliveries_claim_idx
    ON deliveries (channel, next_attempt_at)
    WHERE status = 'pending';

-- Cancelling pending deliveries when a user unsubscribes / a token is disabled.
CREATE INDEX deliveries_pending_subscription_idx
    ON deliveries (subscription_id)
    WHERE status = 'pending';

-- Sweep for rows whose lease expired on their last attempt.
CREATE INDEX deliveries_pending_locked_until_idx
    ON deliveries (locked_until)
    WHERE status = 'pending' AND locked_until IS NOT NULL;

CREATE TRIGGER deliveries_touch_updated_at
    BEFORE UPDATE ON deliveries
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

-- +goose Down
DROP TABLE IF EXISTS deliveries;
DROP TABLE IF EXISTS user_transactions;
