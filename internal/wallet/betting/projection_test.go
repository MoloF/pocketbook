package betting

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/money"
)

// MEC-PROJECTIONS: the states of a player in any order and with repeats give
// one projection, the one of the greatest version, and a tombstone keeps an
// older state from bringing the player back.
func TestPlayerStatesInAnyOrderGiveOneProjection(t *testing.T) {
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
			if _, err := ApplyPlayer(f.ctx, f.pool, delivery); err != nil {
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
			t.Fatalf("round %d: the projection has version %d, deleted %v; want the tombstone of version 4", round, version, deleted)
		}
	}

	// The tombstone answers the bets of the player.
	req := f.request()
	req.PlayerId = player.String()
	response, err := f.place(req)
	if err != nil || response.GetRejected().GetCode().String() != "PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED" {
		t.Errorf("a bet of the deleted player = %v, %v; want PLAYER_BLOCKED", response, err)
	}
}

func TestPlayerStatesThatCannotBeKeptAreRefused(t *testing.T) {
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
			if _, err := ApplyPlayer(f.ctx, f.pool, tt.event); !errors.Is(err, ErrInvalidPlayer) {
				t.Errorf("ApplyPlayer = %v, want ErrInvalidPlayer", err)
			}
		})
	}
}

// The same for the line: a selection keeps its state of the greatest
// version, whatever order its states come in.
func TestLineStatesInAnyOrderGiveOneState(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	selection := uuid.Must(uuid.NewV7())
	states := []*linev1.LineUpdated{
		lineUpdated(selection, "1.5", open, 1),
		lineUpdated(selection, "1.7", linev1.MarketStatus_MARKET_STATUS_SUSPENDED, 2),
		lineUpdated(selection, "1.9", open, 3),
	}
	for round := range 20 {
		line := NewLine(staleAfter, func() time.Time { return now })
		var deliveries []*linev1.LineUpdated
		for _, state := range states {
			for range 1 + rand.IntN(3) {
				deliveries = append(deliveries, state)
			}
		}
		rand.Shuffle(len(deliveries), func(i, j int) { deliveries[i], deliveries[j] = deliveries[j], deliveries[i] })
		for i, delivery := range deliveries {
			if err := line.Apply(delivery, Position{Offset: int64(i), Written: now, End: int64(len(deliveries))}); err != nil {
				t.Fatal(err)
			}
		}
		code, _ := line.check(selection, money.Amount{}, false)
		if code.String() != "PLACE_BET_REJECTION_CODE_UNSPECIFIED" {
			t.Fatalf("round %d: a bet on the selection is refused with %s, want it open at version 3", round, code)
		}
		if code, current := line.check(selection, mustAmount("2"), false); current.String() != "1.9" {
			t.Fatalf("round %d: a bet at 2 = %s with the odds %s now, want ODDS_CHANGED with 1.9", round, code, current)
		}
	}
}

// DEC-100115: a tombstone of line.odds takes its selection out of the copy,
// whatever version it had, and a bet on it is refused as on a market that
// takes no bets. The copy holds one selection fewer: its memory is bounded by
// the selections line-service still has.
func TestTombstoneRemovesTheSelection(t *testing.T) {
	f := newFixture(t)
	if response, err := f.place(f.request()); err != nil || response.GetAccepted() == nil {
		t.Fatalf("PlaceBet before the tombstone = %v, %v; want it accepted", response, err)
	}
	before := f.line.Selections()

	at := Position{Partition: 0, Offset: f.offset, Written: f.clock.Now(), End: f.offset + 1}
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
	if err := f.line.Remove(uuid.Must(uuid.NewV7()).String(), Position{Offset: at.Offset + 1, End: at.Offset + 2}); err != nil {
		t.Errorf("Remove of an unknown selection = %v, want nil", err)
	}
	// A tombstone whose key is no selection cannot be read.
	if err := f.line.Remove("home", Position{Offset: at.Offset + 2, End: at.Offset + 3}); !errors.Is(err, ErrInvalidState) {
		t.Errorf("Remove of the key \"home\" = %v, want ErrInvalidState", err)
	}
}

func TestLineStatesThatCannotBeKeptAreRefused(t *testing.T) {
	line := NewLine(staleAfter, time.Now)
	tests := []struct {
		name  string
		state *linev1.LineUpdated
	}{
		{"a selection that is no UUID", func() *linev1.LineUpdated {
			s := lineUpdated(uuid.Must(uuid.NewV7()), "2", open, 1)
			s.SelectionId = "home"
			return s
		}()},
		{"version zero", lineUpdated(uuid.Must(uuid.NewV7()), "2", open, 0)},
		{"odds that are no number", lineUpdated(uuid.Must(uuid.NewV7()), "evens", open, 1)},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := line.Apply(tt.state, Position{Offset: int64(i), End: int64(i + 1)}); !errors.Is(err, ErrInvalidState) {
				t.Errorf("Apply = %v, want ErrInvalidState", err)
			}
		})
	}
}

// DEC-100112: the copy of the line is ready once it has read every
// partition up to the end it had at the start, and until then PlaceBet is
// UNAVAILABLE.
func TestNoBetsBeforeTheLineIsReadUpToDate(t *testing.T) {
	f := newFixture(t)
	line := NewLine(staleAfter, f.clock.Now)
	f.server.line = line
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
		if err := line.Apply(state, Position{Partition: step.partition, Offset: step.offset, Written: f.clock.Now(), End: step.offset + 1}); err != nil {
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

func TestLagOfTheLine(t *testing.T) {
	c := &clock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	line := NewLine(staleAfter, c.Now)
	if got := line.Lag(); got != 0 {
		t.Fatalf("Lag of an empty copy = %s, want 0", got)
	}
	// Partition 0 at its end, partition 1 three messages behind, its last
	// message read written now.
	line.Skip(Position{Partition: 0, Offset: 4, Written: c.Now(), End: 5})
	line.Skip(Position{Partition: 1, Offset: 1, Written: c.Now(), End: 5})
	c.advance(7 * time.Second)
	if got := line.Lag(); got != 7*time.Second {
		t.Errorf("Lag = %s, want the 7s of partition 1", got)
	}
	line.Skip(Position{Partition: 1, Offset: 4, Written: c.Now(), End: 5})
	if got := line.Lag(); got != 0 {
		t.Errorf("Lag after partition 1 came to its end = %s, want 0", got)
	}
}

// MEC-BET-STATUS: the status of a bet is a projection of its latches.
func TestStatusOfABetComesFromItsLatches(t *testing.T) {
	at := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	later := at.Add(time.Hour)
	tests := []struct {
		name                string
		settledAt, voidedAt *time.Time
		want                Status
	}{
		{"accepted", nil, nil, StatusAccepted},
		{"settled", &later, nil, StatusSettled},
		{"voided before it was settled", nil, &later, StatusVoided},
		{"voided after it was settled", &at, &later, StatusVoided},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bet := Bet{AcceptedAt: at, SettledAt: tt.settledAt, VoidedAt: tt.voidedAt}
			if got := bet.Status(); got != tt.want {
				t.Errorf("Status = %s, want %s", got, tt.want)
			}
		})
	}
}
