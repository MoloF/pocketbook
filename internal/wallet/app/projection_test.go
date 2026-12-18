package app_test

import (
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// A player's states in any order and with repeats give one copy, the
// greatest version's, and a tombstone keeps an older state from bringing
// the player back.
func TestPlayers_anyOrder(t *testing.T) {
	f := newFixture(t)
	player := uuid.Must(uuid.NewV7())
	states := []*playerv1.PlayerUpdated{
		playerUpdated(f.brand, player, 1, active, "", false),
		playerUpdated(f.brand, player, 2, playerv1.PlayerStatus_PLAYER_STATUS_BLOCKED, "50", false),
		playerUpdated(f.brand, player, 3, active, "100", false),
		playerUpdated(f.brand, player, 4, active, "", true),
	}
	for round := range 20 {
		var deliveries []*playerv1.PlayerUpdated
		for _, state := range states {
			for range 1 + rand.IntN(3) {
				deliveries = append(deliveries, state)
			}
		}
		rand.Shuffle(len(deliveries), func(i, j int) { deliveries[i], deliveries[j] = deliveries[j], deliveries[i] })
		for _, delivery := range deliveries {
			if _, err := f.players.Apply(f.ctx, delivery); err != nil {
				t.Fatal(err)
			}
		}
		var version int64
		var deleted bool
		err := f.pool.QueryRow(f.ctx, `SELECT version, deleted_at IS NOT NULL FROM bet.player_projection WHERE player_id = $1`, player).Scan(&version, &deleted)
		if err != nil {
			t.Fatal(err)
		}
		if version != 4 || !deleted {
			t.Fatalf("round %d: the copy has version %d, deleted %v; want the tombstone of version 4", round, version, deleted)
		}
	}

	// The tombstone answers the player's bets.
	req := f.request()
	req.PlayerId = player.String()
	response, err := f.place(req)
	if err != nil || response.GetRejected().GetCode().String() != "PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED" {
		t.Errorf("a bet of the deleted player = %v, %v; want PLAYER_BLOCKED", response, err)
	}
}

// A player's state the copy cannot keep is betting.ErrInvalidPlayer, which
// the consumer sends to the dead-letter topic.
func TestPlayers_invalidStates(t *testing.T) {
	f := newFixture(t)
	brand, player := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	tests := []struct {
		name  string
		event *playerv1.PlayerUpdated
	}{
		{"a player that is no UUID", func() *playerv1.PlayerUpdated {
			e := playerUpdated(brand, player, 1, active, "", false)
			e.PlayerId = "42"
			return e
		}()},
		{"no brand", func() *playerv1.PlayerUpdated {
			e := playerUpdated(brand, player, 1, active, "", false)
			e.Envelope.BrandId = ""
			return e
		}()},
		{"version zero", playerUpdated(brand, player, 0, active, "", false)},
		{"a daily limit that is no number", playerUpdated(brand, player, 1, active, "much", false)},
		{"a negative daily limit", playerUpdated(brand, player, 1, active, "-1", false)},
		{"a currency longer than the column", func() *playerv1.PlayerUpdated {
			e := playerUpdated(brand, player, 1, active, "", false)
			e.Currency = "DOLLARSUS"
			return e
		}()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := f.players.Apply(f.ctx, tt.event); !errors.Is(err, betting.ErrInvalidPlayer) {
				t.Errorf("Apply = %v, want ErrInvalidPlayer", err)
			}
		})
	}
}

// A tombstone of line.odds takes its selection out of the copy, whatever
// version it had, and a bet on it is refused as on a market that takes no
// bets. The copy holds one selection fewer: line-service's live selections
// bound its memory.
func TestPlaceBet_tombstone(t *testing.T) {
	f := newFixture(t)
	if response, err := f.place(f.request()); err != nil || response.GetAccepted() == nil {
		t.Fatalf("PlaceBet before the tombstone = %v, %v; want it accepted", response, err)
	}
	before := f.line.Selections()

	at := betting.Position{Partition: 0, Offset: f.offset, Written: f.clock.Now(), End: f.offset + 1}
	if err := f.line.Remove(f.selection.String(), at); err != nil {
		t.Fatalf("Remove = %v", err)
	}
	if got := f.line.Selections(); got != before-1 {
		t.Errorf("the copy holds %d selections after the tombstone, want %d", got, before-1)
	}
	response, err := f.place(f.request())
	if err != nil {
		t.Fatalf("PlaceBet after the tombstone: %v", err)
	}
	if code := response.GetRejected().GetCode(); code != walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_MARKET_SUSPENDED {
		t.Errorf("PlaceBet after the tombstone = %v, want MARKET_SUSPENDED", response)
	}
	// A tombstone of a selection the copy does not have changes nothing and
	// is no error: the copy may have started after the market closed.
	if err := f.line.Remove(uuid.Must(uuid.NewV7()).String(), betting.Position{Offset: at.Offset + 1, End: at.Offset + 2}); err != nil {
		t.Errorf("Remove of an unknown selection = %v, want nil", err)
	}
	// A tombstone whose key is no selection cannot be read.
	if err := f.line.Remove("home", betting.Position{Offset: at.Offset + 2, End: at.Offset + 3}); !errors.Is(err, betting.ErrInvalidState) {
		t.Errorf("Remove of the key \"home\" = %v, want ErrInvalidState", err)
	}
}

// The line's copy is ready once it has read every partition up to the end
// it had at the start, and until then PlaceBet is UNAVAILABLE.
func TestPlaceBet_lineNotRead(t *testing.T) {
	f := newFixture(t)
	line := betting.NewLine(staleAfter, f.clock.Now)
	f.useLine(line)
	req := f.request()

	if _, err := f.place(req); status.Code(err) != codes.Unavailable {
		t.Fatalf("PlaceBet before the reader started = %v, want UNAVAILABLE", err)
	}
	line.StartFrom(map[int32]int64{0: 2, 1: 1})
	steps := []struct {
		name      string
		partition int32
		offset    int64
		wantReady bool
	}{
		{"the first message of partition 0", 0, 0, false},
		{"the one message of partition 1", 1, 0, false},
		{"the last message of partition 0", 0, 1, true},
	}
	for _, step := range steps {
		state := lineUpdated(f.selection, "1.85", open, step.offset+1)
		if err := line.Apply(state, betting.Position{Partition: step.partition, Offset: step.offset, Written: f.clock.Now(), End: step.offset + 1}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-line.Ready():
			if !step.wantReady {
				t.Fatalf("after %s the line is ready, want it not yet", step.name)
			}
		default:
			if step.wantReady {
				t.Fatalf("after %s the line is not ready, want it ready", step.name)
			}
			if _, err := f.place(req); status.Code(err) != codes.Unavailable {
				t.Fatalf("PlaceBet after %s = %v, want UNAVAILABLE", step.name, err)
			}
		}
	}
	if response, err := f.place(req); err != nil || response.GetAccepted() == nil {
		t.Errorf("PlaceBet once the line is ready = %v, %v; want it accepted", response, err)
	}
}

// The scenario itself refuses a bet before the line is read, whatever entry
// point calls it: a refusal checked against a part of the line would be
// stored under the client's key for good.
func TestPlaceBet_notReadyStoresNothing(t *testing.T) {
	f := newFixture(t)
	f.useLine(betting.NewLine(staleAfter, f.clock.Now))
	before := f.written()

	_, err := f.wallet.PlaceBet(f.ctx, app.BetRequest{
		BrandID:   ids.BrandID{UUID: f.brand},
		PlayerID:  ids.PlayerID{UUID: f.player},
		Key:       uuid.Must(uuid.NewV7()).String(),
		Selection: betting.Selection{ID: ids.SelectionID{UUID: f.selection}, Odds: mustAmount("1.85"), OddsVersion: 1},
		Stake:     mustAmount("10"),
		Currency:  "USD",
	})
	if !errors.Is(err, app.ErrNotReady) {
		t.Fatalf("PlaceBet before the line is read = %v, want ErrNotReady", err)
	}
	if after := f.written(); after != before {
		t.Errorf("written %+v, want %+v: nothing, not even the key", after, before)
	}
}

// Before the line is read every PlaceBet is UNAVAILABLE, a request that
// cannot be read among them: the API asks before it reads the request.
func TestPlaceBet_notReadyBeforeReading(t *testing.T) {
	f := newFixture(t)
	f.useLine(betting.NewLine(staleAfter, f.clock.Now))
	req := f.request()
	req.BrandId = "not a brand"

	_, err := f.place(req)
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "the service is still reading the line: try again" {
		t.Errorf("a malformed PlaceBet before the line is read = %v, want UNAVAILABLE with the text of a start", err)
	}
}
