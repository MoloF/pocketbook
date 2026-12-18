package app_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/grpcapi"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// After Erase nothing the service has opens the player's data. A ciphertext
// copied before the erasure opens with no data key the service still holds;
// the profile is NOT_FOUND, the email finds nobody, the key and the index
// are gone and the row keeps no ciphertext. A second Erase writes no event,
// a Register of the erased player is refused, and a player that never
// registered is erased into a tombstone that refuses a later Register too.
func TestErase_dataUnreadable(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	id := f.register(email)
	if _, err := f.api.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: f.brand.String(), PlayerId: id.String(), DocumentNumber: marker("doc")}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.api.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: id.String(), Limits: &playerv1.Limits{DailyStake: "50"}}); err != nil {
		t.Fatal(err)
	}
	survivor := f.register(marker("survivor") + "@example.test")
	var fullName, mail, document []byte
	if err := f.pool.QueryRow(f.ctx, `SELECT full_name, email, document_number FROM player.players WHERE player_id = $1`, id).Scan(&fullName, &mail, &document); err != nil {
		t.Fatal(err)
	}
	copied := [][]byte{fullName, mail, document}

	f.erase(id)

	keys := f.heldKeys(id)
	if len(keys) != 1 {
		t.Fatalf("player_keys has %d keys, want the one of the survivor %s", len(keys), survivor)
	}
	checkNoneOpens(t, keys, id, copied)

	if _, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetProfile of the erased player = %v, want NOT_FOUND", err)
	}
	if _, err := f.players.FindByEmail(f.ctx, ids.BrandID{UUID: f.brand}, pii.String(email)); !errors.Is(err, profile.ErrNotFound) {
		t.Fatalf("FindByEmail of the erased player = %v, want nothing", err)
	}
	indexed := f.count(`SELECT count(*) FROM player.player_index WHERE player_id = $1`, id)
	ciphertexts := f.count(`SELECT num_nonnulls(full_name, email, document_number) FROM player.players WHERE player_id = $1 AND erased_at IS NOT NULL`, id)
	if indexed != 0 || ciphertexts != 0 {
		t.Fatalf("after Erase the index has %d rows of the player and its row %d ciphertexts, want none", indexed, ciphertexts)
	}

	events := f.events(id)
	last := events[len(events)-1]
	if !last.GetDeleted() || last.GetEnvelope().GetEntityVersion() != 3 || last.GetLimits().GetDailyStake() != "50" || last.GetCurrency() != "USD" {
		t.Fatalf("the last event is %v, want deleted at version 3 with the state of the player", last)
	}
	f.erase(id)
	if again := f.events(id); len(again) != len(events) {
		t.Fatalf("Erase again wrote %d events, want none", len(again)-len(events))
	}
	_, err := f.api.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: id.String(), FullName: "Back", Email: email, Currency: "USD"})
	if code, reason := codeAndReason(err); code != codes.FailedPrecondition || reason != grpcapi.ReasonPlayerErased {
		t.Fatalf("Register of the erased player = %v, want FAILED_PRECONDITION %s", err, grpcapi.ReasonPlayerErased)
	}
	if _, err := f.api.Erase(f.ctx, &playerv1.EraseRequest{BrandId: uuid.Must(uuid.NewV7()).String(), PlayerId: survivor.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("Erase of a player of another brand = %v, want NOT_FOUND", err)
	}
	checkTombstone(f)
}

// heldKeys unwraps every data key the service still holds, and fails the
// test if the erased player's is among them.
func (f *fixture) heldKeys(erased uuid.UUID) [][]byte {
	f.t.Helper()
	type keyRow struct {
		owner   uuid.UUID
		wrapped []byte
	}
	rows, err := f.pool.Query(f.ctx, `SELECT player_id, wrapped FROM player.player_keys`)
	if err != nil {
		f.t.Fatal(err)
	}
	held, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (keyRow, error) {
		var k keyRow
		return k, row.Scan(&k.owner, &k.wrapped)
	})
	if err != nil {
		f.t.Fatal(err)
	}
	var keys [][]byte
	for _, k := range held {
		if k.owner == erased {
			f.t.Fatal("the key of the erased player is still in player_keys")
		}
		key, err := f.keys.Unwrap(k.owner.String(), k.wrapped)
		if err != nil {
			f.t.Fatal(err)
		}
		keys = append(keys, key)
	}
	return keys
}

// checkNoneOpens tries every key on every ciphertext of the erased player,
// in every field.
func checkNoneOpens(t *testing.T, keys [][]byte, erased uuid.UUID, ciphertexts [][]byte) {
	t.Helper()
	for _, key := range keys {
		for _, value := range ciphertexts {
			for _, field := range []string{"full_name", "email", "document_number"} {
				if _, err := pii.Open(key, erased.String(), field, value); err == nil {
					t.Fatalf("a ciphertext of the erased player opens with a key the service holds")
				}
			}
		}
	}
}

// checkTombstone erases a player that never registered: one event, deleted
// at version 1, and a tombstone that refuses a later Register.
func checkTombstone(f *fixture) {
	t := f.t
	t.Helper()
	stranger := uuid.Must(uuid.NewV7())
	if _, err := f.api.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: stranger.String()}); err != nil {
		t.Fatalf("Erase of a player that never registered: %v", err)
	}
	tombstone := f.events(stranger)
	if len(tombstone) != 1 || !tombstone[0].GetDeleted() || tombstone[0].GetEnvelope().GetEntityVersion() != 1 {
		t.Fatalf("the events of the tombstone are %v, want one deleted at version 1", tombstone)
	}
	_, err := f.api.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: stranger.String(), FullName: "Late", Email: "late@example.test", Currency: "USD"})
	if code, reason := codeAndReason(err); code != codes.FailedPrecondition || reason != grpcapi.ReasonPlayerErased {
		t.Fatalf("Register over the tombstone = %v, want FAILED_PRECONDITION %s", err, grpcapi.ReasonPlayerErased)
	}
}

// The link of a player to its user in Keycloak is recorded as soon as BFF
// has made the user, and the erasure answers it, a repeated erasure too, so
// that BFF removes the user by its id and never searches the realm for it.
// A later link replaces the first.
func TestErase_recordedLogin(t *testing.T) {
	f := newFixture(t)
	player := f.register(marker("email") + "@example.test")
	first, login := newLogin(), newLogin()
	if err := f.recordLogin(player, first); err != nil {
		t.Fatal(err)
	}
	if err := f.recordLogin(player, login); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		erased, err := f.api.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: player.String()})
		if err != nil || !proto.Equal(erased.GetLogin(), login) {
			t.Fatalf("erasure %d answered %v, %v; want the link recorded last, %v", i+1, erased.GetLogin(), err, login)
		}
	}
	never := f.register(marker("email") + "@example.test")
	if erased, err := f.api.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: never.String()}); err != nil || erased.GetLogin() != nil {
		t.Fatalf("the erasure of a player with no link answered %v, %v; want none", erased.GetLogin(), err)
	}
}
