-- +goose NO TRANSACTION
-- +goose Up

-- The indexes the screens of stage 11 read by, built without a lock that
-- stops a write: CONCURRENTLY, which takes no transaction, so this file runs
-- outside one, a statement at a time. A bet, a deposit and a settlement go
-- on while an index is built.
--
-- A build CONCURRENTLY that fails, cancelled, out of its time, its
-- connection broken, leaves its index behind INVALID: no query reads it,
-- and goose records no version, so the file runs again. Every index is
-- therefore dropped, if it is there, before it is built, never skipped by
-- IF NOT EXISTS: a rerun rebuilds what a failed build left.

-- The bets of a brand in one status, the newest first: the filter of the
-- back-office (DEC-100169). The index of the brand alone serves the list
-- without a status.
DROP INDEX CONCURRENTLY IF EXISTS bet.bets_brand_status_newest_idx;
CREATE INDEX CONCURRENTLY bets_brand_status_newest_idx ON bet.bets (brand_id, status, accepted_at DESC, id DESC);

-- The entries of an account in the order of their operations, whose ids are
-- UUID v7: a page of the operations of a player reads each of its few
-- accounts backwards from here, up to the size of the page, whatever its
-- history (ListPlayerOperations). It takes the place of the index of the
-- account alone, which it serves as well: the table of the entries, written
-- by every bet, keeps the number of its indexes.
DROP INDEX CONCURRENTLY IF EXISTS wallet.ledger_entries_account_tx_idx;
CREATE INDEX CONCURRENTLY ledger_entries_account_tx_idx ON wallet.ledger_entries (account_id, tx_id);

-- The index of the account alone goes only once its replacement is valid:
-- without either, a page of the entries of a player would read the largest
-- table of the ledger on the pool the bets are placed with. The check
-- stops the file here otherwise, and goose records no version.
-- +goose StatementBegin
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_index AS i
    JOIN pg_class AS c ON c.oid = i.indexrelid
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = 'wallet' AND c.relname = 'ledger_entries_account_tx_idx' AND i.indisvalid
  ) THEN
    RAISE EXCEPTION 'wallet.ledger_entries_account_tx_idx is not valid: ledger_entries_account_id_idx stays';
  END IF;
END
$$;
-- +goose StatementEnd

DROP INDEX CONCURRENTLY IF EXISTS wallet.ledger_entries_account_id_idx;
