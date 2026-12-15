-- +goose NO TRANSACTION
-- +goose Up

-- The players of a brand, the newest first, a page after a page: the list of
-- the back-office (DEC-100169) reads them through this index. CONCURRENTLY,
-- so that a registration goes on while it is built; it takes no
-- transaction, and this file runs outside one. A build that fails leaves
-- the index INVALID and goose records no version, so the index is dropped,
-- if it is there, before it is built: a rerun rebuilds it instead of
-- skipping it.
DROP INDEX CONCURRENTLY IF EXISTS player.players_brand_newest_idx;
CREATE INDEX CONCURRENTLY players_brand_newest_idx ON player.players (brand_id, created_at DESC, player_id);
