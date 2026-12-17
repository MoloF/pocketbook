-- +goose NO TRANSACTION
-- +goose Up

-- Root, the staff of every brand, searches for players too, and the journal
-- names it by its own role.
--
-- The new check comes NOT VALID: the ALTER TABLE holds its lock only for the
-- change of the catalog, and every row written from then on is checked.
-- VALIDATE then reads the old rows under a lock that lets a read of a profile
-- and its row of the journal through. Outside a transaction, the lock of the
-- first statement ends before the second reads the table.
ALTER TABLE player.access_audit
  DROP CONSTRAINT access_audit_actor_role_check,
  ADD CONSTRAINT access_audit_actor_role_check CHECK (actor_role IN ('player', 'support', 'finance', 'admin', 'root')) NOT VALID;

ALTER TABLE player.access_audit VALIDATE CONSTRAINT access_audit_actor_role_check;
