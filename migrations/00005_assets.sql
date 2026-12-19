-- Token metadata for rendering ("2.5 USDC" instead of "2500000 of 0xa0b8…").
-- Native assets are not stored here: their symbol and decimals are in chains.
-- No FK from user_transactions: metadata may arrive after the transfer, so
-- readers LEFT JOIN on (chain, asset) and fall back to the raw value.
--
-- Owner: not decided yet (e.g. a job that fetches symbol/decimals on first sight).
-- Readers: dispatcher (rendering), API (history).

-- +goose Up

CREATE TABLE assets (
    chain    TEXT    NOT NULL REFERENCES chains (id),
    asset    TEXT    NOT NULL,
    symbol   TEXT,
    decimals SMALLINT CHECK ( decimals BETWEEN 0 AND 36),
    is_spam  BOOLEAN NOT NULL DEFAULT FALSE,
    verified BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chain, asset)
);

CREATE TRIGGER assets_touch_updated_at
    BEFORE UPDATE ON assets
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

-- +goose Down
DROP TABLE IF EXISTS assets;