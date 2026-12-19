-- Local development data for the anvil chain. NOT a migration: production
-- databases must never know about eip155:31337. Idempotent, so `make seed`
-- can run any number of times.
--
-- Watched wallets (anvil's default test mnemonic, lowercased as the schema
-- requires for eip155):
--   account #1 0x70997970c51812dc3a010c7d01b50e0d17dc79c8  user "dev-1"
--   account #2 0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc  user "dev-2"
-- Account #0 (0xf39f...2266) is the sender used by `make txgen` and is not
-- watched, so only incoming transfers to #1/#2 and outgoing ones from them
-- produce notifications.

BEGIN;

INSERT INTO chains (id, name, native_symbol, native_decimals, enabled)
VALUES ('eip155:31337', 'Anvil (local)', 'ETH', 18, true)
ON CONFLICT (id) DO UPDATE SET enabled = true;

-- One user + one wallet + one push token per watched address. Users have no
-- natural key, so a user is created only if its wallet is not watched yet.
WITH dev (label, address, push_token) AS (
    VALUES ('dev-1', '0x70997970c51812dc3a010c7d01b50e0d17dc79c8', 'dev-apns-token-1'),
           ('dev-2', '0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc', 'dev-apns-token-2')
),
missing AS (
    SELECT d.* FROM dev d
    WHERE NOT EXISTS (
        SELECT 1 FROM user_wallets w
        WHERE w.chain = 'eip155:31337' AND w.address = d.address AND w.deleted_at IS NULL
    )
),
new_users AS (
    -- secret_hash is a placeholder: dev users never authenticate.
    INSERT INTO users (secret_hash, platform)
    SELECT '\x00'::bytea, 'ios' FROM missing
    RETURNING id
),
paired AS (
    -- Give each missing wallet one of the new user ids. The users are
    -- identical placeholders, so which id goes with which wallet is irrelevant.
    SELECT m.*, u.id AS user_id
    FROM (SELECT *, row_number() OVER () AS n FROM missing) m
    JOIN (SELECT id, row_number() OVER (ORDER BY id) AS n FROM new_users) u USING (n)
),
new_wallets AS (
    INSERT INTO user_wallets (user_id, chain, address, label)
    SELECT user_id, 'eip155:31337', address, label FROM paired
)
INSERT INTO user_subscriptions (user_id, channel, target)
SELECT user_id, 'apns', push_token FROM paired
ON CONFLICT DO NOTHING;

COMMIT;
