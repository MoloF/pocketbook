-- +goose Up

-- What the settlement of a bet leaves on it (MEC-BET-STATUS, RM-0009).
--
-- outcome, result_version and payout are those of the latest version of the
-- result applied to the bet: a resettlement changes them, the latch
-- settled_at stays. The three are set exactly when settled_at is: the table
-- lets in neither a settled bet without its result nor a result without the
-- latch.
--
-- version is the version of the bet, the entity_version of its events in
-- bet.events: BetAccepted carries 1, and every state applied after it, a
-- settlement, a resettlement or a void, adds one.
--
-- manual_settlement_at is the latch of a settlement by hand. No code sets it
-- yet; once it is set, the results that come later are not applied.
ALTER TABLE bet.bets
  ADD COLUMN outcome text,
  ADD COLUMN result_version bigint,
  ADD COLUMN payout numeric(36,18),
  ADD COLUMN version bigint NOT NULL DEFAULT 1,
  ADD COLUMN manual_settlement_at timestamptz,
  ADD CONSTRAINT bets_result_with_settled_at CHECK (
    (settled_at IS NULL) = (outcome IS NULL)
    AND (settled_at IS NULL) = (result_version IS NULL)
    AND (settled_at IS NULL) = (payout IS NULL)
  ),
  ADD CONSTRAINT bets_outcome_not_empty CHECK (outcome <> ''),
  ADD CONSTRAINT bets_result_version_from_one CHECK (result_version >= 1),
  ADD CONSTRAINT bets_payout_not_negative CHECK (payout >= 0),
  ADD CONSTRAINT bets_version_from_one CHECK (version >= 1),
  ADD CONSTRAINT bets_manual_after_accepted CHECK (manual_settlement_at >= accepted_at);
