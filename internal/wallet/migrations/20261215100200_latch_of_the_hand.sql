-- +goose NO TRANSACTION
-- +goose Up

-- The settlement by hand (DEC-100168) sets manual_settlement_at, and
-- settled_at with it when the bet had no settlement yet. Such a bet keeps
-- the version of the last result of the feed applied before the hand, 0
-- when there was none: version 0 of a result is only that of a bet settled
-- by hand. A bet settled by hand is settled.
--
-- The constraints come NOT VALID first: the ALTER TABLE holds its lock of
-- the table only for the change of the catalog, and every row written from
-- then on is checked. VALIDATE then reads the rows there were under a lock
-- that lets a bet and a settlement through. This file runs outside a
-- transaction, so that the lock of the first statement ends before the
-- second reads the table. The one ALTER TABLE replaces the check of the
-- version of a result at once, so no row is ever written without one; it
-- drops a check of the hand that an earlier form of these migrations may
-- have made.
ALTER TABLE bet.bets
  DROP CONSTRAINT bets_result_version_from_one,
  ADD CONSTRAINT bets_result_version_from_one CHECK (result_version >= 1 OR (result_version = 0 AND manual_settlement_at IS NOT NULL)) NOT VALID,
  DROP CONSTRAINT IF EXISTS bets_manual_is_settled,
  ADD CONSTRAINT bets_manual_is_settled CHECK (manual_settlement_at IS NULL OR settled_at IS NOT NULL) NOT VALID;

ALTER TABLE bet.bets VALIDATE CONSTRAINT bets_result_version_from_one;
ALTER TABLE bet.bets VALIDATE CONSTRAINT bets_manual_is_settled;
