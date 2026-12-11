-- +goose Up

-- The version of an account: how many times its balance has changed. Every
-- debit and every credit of the account adds one, in the update that moves
-- the money and under the lock of its row, so the version only grows and two
-- states of an account never share one.
--
-- The balance of a player in a currency is its cash and its hold, and the
-- version of that balance, which BalanceChanged carries, is the sum of the
-- versions of the two accounts. A house account keeps no balance, and its
-- version stays zero.
ALTER TABLE wallet.accounts
  ADD COLUMN version bigint NOT NULL DEFAULT 0 CHECK (version >= 0);
