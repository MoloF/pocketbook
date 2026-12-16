-- +goose Up

-- A member of staff who finds a player by its email is written to the
-- journal too (DEC-100169): who searched with which role, whose player the
-- search found, in which trace. A member of staff is known by the subject
-- of its token, its login in the realm and no UUID, so the actor is text
-- now: 1 to 255 bytes, never the zero UUID a player that was never set would
-- leave. A player reads its own profile and nothing else; the staff
-- searches and reads nothing of a profile.
--
-- The change of the type rewrites the table under ACCESS EXCLUSIVE: while
-- it runs, GetProfile waits for its row of the journal, and with it every
-- read of a profile. That is accepted here. The journal holds a row a read
-- of a profile, a small table that the rewrite passes in a moment, and the
-- path it holds up carries no money: a bet, a deposit and a settlement do
-- not touch player-service. A journal grown large would take a column of
-- its own, added and filled apart, instead.
ALTER TABLE player.access_audit
  DROP CONSTRAINT access_audit_actor_id_check,
  DROP CONSTRAINT access_audit_actor_role_check,
  DROP CONSTRAINT access_audit_purpose_check;
ALTER TABLE player.access_audit ALTER COLUMN actor_id TYPE text;
ALTER TABLE player.access_audit
  ADD CONSTRAINT access_audit_actor_id_check CHECK (octet_length(actor_id) BETWEEN 1 AND 255 AND actor_id <> '00000000-0000-0000-0000-000000000000'),
  ADD CONSTRAINT access_audit_actor_role_check CHECK (actor_role IN ('player', 'support', 'finance', 'admin')),
  ADD CONSTRAINT access_audit_purpose_check CHECK (purpose IN ('self_view', 'staff_search')),
  ADD CONSTRAINT access_audit_purpose_of_role CHECK ((purpose = 'self_view') = (actor_role = 'player'));
