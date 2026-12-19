-- Forget everything the pipeline stored about one chain, so a restarted
-- (empty) anvil starts from block 0 again. Keeps the chains row and the
-- watched wallets. Usage: psql -v chain=eip155:31337 -f dev/reset-chain.sql
--
-- Without this, the cursor would point past the new chain's head, and the
-- identical transactions a fresh anvil produces (same sender, nonce and data
-- → same tx hash) would be dropped as duplicates by UNIQUE (wallet_id, event_id).

BEGIN;
DELETE FROM user_transactions WHERE chain = :'chain';  -- deliveries cascade
DELETE FROM reorg_events      WHERE chain = :'chain';
DELETE FROM blocks            WHERE chain = :'chain';
DELETE FROM chain_cursors     WHERE chain = :'chain';
DELETE FROM assets            WHERE chain = :'chain';
COMMIT;
