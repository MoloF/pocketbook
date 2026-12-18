// Package store keeps player-service's players: the player schema's sqlc
// queries, with their rows turned into the domain's types. It is the store
// layer: the scenarios in app call it on the pool or inside their
// transactions, and it never commits. It holds personal values only sealed;
// sealing and opening are the scenarios' work. A function that takes a brand
// sees only that brand's players: one of another brand is not there.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store/playerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// DB is what the functions run on: a pool, a connection or a transaction.
type DB = playerdb.DBTX

// queries keeps no state: every method takes the DB it runs on.
var queries = playerdb.New()

// The unique indexes whose violation is an answer, not a failure.
const (
	emailIndex = "player_index_brand_email_unique"
	loginIndex = "player_logins_user_unique"
)

// Holder is the live player that holds an email in a brand.
type Holder struct {
	PlayerID ids.PlayerID
	// Finished tells whether its login is made.
	Finished bool
	// KeyHash is the SHA-256 of an unfinished registration's key.
	KeyHash []byte
	// Expired tells whether the registration has outlived its time to live
	// by the database's clock.
	Expired bool
}

// LockEmailHolder locks the player that holds the email's blind index, and
// the index, until the transaction ends; held is false when no player holds
// it.
func LockEmailHolder(ctx context.Context, db DB, brandID ids.BrandID, index []byte, ttl time.Duration) (holder Holder, held bool, err error) {
	row, err := queries.LockEmailHolder(ctx, db, playerdb.LockEmailHolderParams{BrandID: brandID.UUID, EmailHmac: index, TtlSeconds: ttl.Seconds()})
	if errors.Is(err, pgx.ErrNoRows) {
		return Holder{}, false, nil
	}
	if err != nil {
		return Holder{}, false, err
	}
	return Holder{PlayerID: ids.PlayerID{UUID: row.PlayerID}, Finished: row.Finished, KeyHash: row.SignupKeyHash, Expired: row.Expired}, true, nil
}

// NewPlayer is a registration as the table keeps it: the personal fields
// sealed, the key only as its hash.
type NewPlayer struct {
	PlayerID ids.PlayerID
	BrandID  ids.BrandID
	Currency money.Currency
	FullName []byte
	Email    []byte
	KeyHash  []byte
}

// InsertPlayer writes the player active at version 1, its registration
// unfinished. inserted is false when the player_id has a row already, live or
// erased.
func InsertPlayer(ctx context.Context, db DB, player NewPlayer) (inserted bool, err error) {
	rows, err := queries.InsertPlayer(ctx, db, playerdb.InsertPlayerParams{
		PlayerID:      player.PlayerID.UUID,
		BrandID:       player.BrandID.UUID,
		Currency:      player.Currency.String(),
		FullName:      player.FullName,
		Email:         player.Email,
		SignupKeyHash: player.KeyHash,
	})
	return rows == 1, err
}

// Existing is the row a player_id has, whoever wrote it.
type Existing struct {
	BrandID ids.BrandID
	Erased  bool
}

// FindExisting reads the player_id's row, of any brand, without a lock;
// found is false when it has none.
func FindExisting(ctx context.Context, db DB, playerID ids.PlayerID) (existing Existing, found bool, err error) {
	row, err := queries.GetPlayerState(ctx, db, playerID.UUID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Existing{}, false, nil
	}
	if err != nil {
		return Existing{}, false, err
	}
	return Existing{BrandID: ids.BrandID{UUID: row.BrandID}, Erased: row.ErasedAt != nil}, true, nil
}

// InsertKey keeps the player's wrapped data key.
func InsertKey(ctx context.Context, db DB, playerID ids.PlayerID, wrapped []byte) error {
	return queries.InsertKey(ctx, db, playerdb.InsertKeyParams{PlayerID: playerID.UUID, Wrapped: wrapped})
}

// InsertIndex keeps the player's email index. The brand's unique email index
// refuses an address another player holds: profile.ErrEmailTaken.
func InsertIndex(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID, index []byte) error {
	err := queries.InsertIndex(ctx, db, playerdb.InsertIndexParams{PlayerID: playerID.UUID, BrandID: brandID.UUID, EmailHmac: index})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == emailIndex {
		return profile.ErrEmailTaken
	}
	return err
}

// FinishRegistration marks a live player's login made and drops its key's
// hash. finished is false for one finished before, an erased
// one and one that is not there.
func FinishRegistration(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) (finished bool, err error) {
	rows, err := queries.FinishRegistration(ctx, db, playerdb.FinishRegistrationParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	return rows > 0, err
}

// Registered returns profile.ErrNotFound unless the player is live, its
// registration finished or not.
func Registered(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) error {
	_, err := queries.GetRegistration(ctx, db, playerdb.GetRegistrationParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	return notFound(err)
}

// Erase clears a live player's ciphertexts and key hash, sets erased_at and
// raises the version, with the row locked until the transaction ends.
// erased is false when there is no such live player.
func Erase(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) (state profile.State, erased bool, err error) {
	row, err := queries.ErasePlayer(ctx, db, playerdb.ErasePlayerParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	if errors.Is(err, pgx.ErrNoRows) {
		return profile.State{}, false, nil
	}
	if err != nil {
		return profile.State{}, false, err
	}
	currency, err := money.ParseCurrency(row.Currency)
	if err != nil {
		return profile.State{}, false, err
	}
	return profile.State{Status: profile.Status(row.Status), Currency: currency, DailyStake: row.DailyStake, Version: row.Version}, true, nil
}

// DeleteKey destroys the player's data key, and with it every field it
// sealed.
func DeleteKey(ctx context.Context, db DB, playerID ids.PlayerID) error {
	return queries.DeleteKey(ctx, db, playerID.UUID)
}

// DeleteIndex drops the player's email index.
func DeleteIndex(ctx context.Context, db DB, playerID ids.PlayerID) error {
	return queries.DeleteIndex(ctx, db, playerID.UUID)
}

// InsertTombstone writes a tombstone, version 1, for a player erased before
// it registered. inserted is false when the player_id has a row
// already.
func InsertTombstone(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) (inserted bool, err error) {
	rows, err := queries.InsertTombstone(ctx, db, playerdb.InsertTombstoneParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	return rows == 1, err
}

// notFound turns a read that found no row into profile.ErrNotFound.
func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return profile.ErrNotFound
	}
	return err
}
