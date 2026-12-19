-- Scanner and reorg state. Owner: the ingestion services of each chain family
-- (evm-service today: scanner, block service, reorg verifier). Rows are per
-- chain, so every family can share these tables; a family with a different
-- model can also keep its own tables.

-- +goose Up

-- One row per chain: "published (and confirmed by RabbitMQ) up to this block".
-- block numbers: EVM block / Solana slot / Bitcoin height.
-- Advance with an upsert guarded by last_published_block < EXCLUDED.last_published_block
-- so a delayed or duplicate scanner can never move it backwards.
CREATE TABLE chain_cursors (
    chain                TEXT        PRIMARY KEY REFERENCES chains (id),
    last_published_block BIGINT      NOT NULL CHECK (last_published_block >= 0),
    last_hash            TEXT        CHECK (last_hash ~ '^\S{1,128}$'),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TRIGGER chain_cursors_touch_updated_at
    BEFORE UPDATE ON chain_cursors
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();


-- Recently processed blocks. The scanner publishes only numbers; the block
-- service fetches each block once and upserts its header here (a reorged block
-- is overwritten with the new canonical one). An async continuity check walks
-- the rows: every block's parent row must exist (no gap) and its hash must equal
-- parent_hash (no reorg). Pruned to a recent window.
CREATE TABLE blocks (
    chain         TEXT        NOT NULL REFERENCES chains (id),
    number        BIGINT      NOT NULL CHECK (number >= 0),
    hash          TEXT        NOT NULL CHECK (hash ~ '^\S{1,128}$'),
    -- The parent's number: number - 1 on EVM, but Solana skips slots, so the
    -- parent slot can be lower. NULL only for a genesis block.
    parent_number BIGINT      CHECK (parent_number >= 0 AND parent_number < number),
    parent_hash   TEXT        NOT NULL CHECK (parent_hash ~ '^\S{1,128}$'),
    block_time    TIMESTAMPTZ NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chain, number),
    CHECK ((parent_number IS NULL) = (number = 0)),
    CHECK (chain NOT LIKE 'eip155:%' OR (
               hash        ~ '^0x[0-9a-f]{64}$'
           AND parent_hash ~ '^0x[0-9a-f]{64}$'
           AND (parent_number IS NULL OR parent_number = number - 1)))
);

-- Pruning: DELETE FROM blocks WHERE processed_at < now() - interval '7 days'.
CREATE INDEX blocks_processed_at_idx ON blocks (processed_at);


-- Detected reorgs. Written by the reorg verifier after it has confirmed the
-- reorg via RPC and found the fork point; it then republishes the replaced
-- range with BlockEvent{Reason: "reorg", ReorgID: id}. The scanner's cursor is
-- not moved: it stays monotonic.
CREATE TABLE reorg_events (
    id             BIGSERIAL   PRIMARY KEY,
    chain          TEXT        NOT NULL REFERENCES chains (id),
    -- The replaced range: from_number is the first block that differs from
    -- what we processed (the block after the common ancestor).
    from_number    BIGINT      NOT NULL CHECK (from_number >= 0),
    to_number      BIGINT      NOT NULL,
    old_hash       TEXT        NOT NULL CHECK (old_hash ~ '^\S{1,128}$'), -- ours at from_number
    new_hash       TEXT        NOT NULL CHECK (new_hash ~ '^\S{1,128}$'), -- canonical at from_number
    status         TEXT        NOT NULL DEFAULT 'detected'
                               CHECK (status IN ('detected', 'republished')),
    detected_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    republished_at TIMESTAMPTZ,
    CHECK (to_number >= from_number),
    CHECK (old_hash <> new_hash),
    CHECK ((status = 'republished') = (republished_at IS NOT NULL)),
    CHECK (chain NOT LIKE 'eip155:%' OR (old_hash ~ '^0x[0-9a-f]{64}$' AND new_hash ~ '^0x[0-9a-f]{64}$'))
);

-- Monitoring and debugging: recent reorgs per chain.
CREATE INDEX reorg_events_chain_detected_at_idx ON reorg_events (chain, detected_at DESC);

-- The verifier's restart sweep: reorgs detected but not yet republished.
CREATE INDEX reorg_events_detected_idx ON reorg_events (id) WHERE status = 'detected';

-- +goose Down
DROP TABLE IF EXISTS reorg_events;
DROP TABLE IF EXISTS blocks;
DROP TABLE IF EXISTS chain_cursors;
