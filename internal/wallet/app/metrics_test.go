package app_test

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
)

// ledgerCounts is what the ledger's metrics hold: ledger_tx_total by kind,
// and how many holds wallet_hold_duration_seconds observed.
type ledgerCounts struct {
	byKind map[string]float64
	holds  uint64
}

func (f *fixture) ledgerCounts() ledgerCounts {
	counts := ledgerCounts{byKind: map[string]float64{}}
	for _, kind := range ledger.Kinds() {
		counts.byKind[kind] = testutil.ToFloat64(f.ledger.Operations(kind))
	}
	counts.holds, _ = f.ledger.Holds()
	return counts
}

// added is what the metrics gained since before: the kinds that grew, and
// the holds observed.
func (c ledgerCounts) added(before ledgerCounts) ledgerCounts {
	grew := ledgerCounts{byKind: map[string]float64{}, holds: c.holds - before.holds}
	for kind, n := range c.byKind {
		if n != before.byKind[kind] {
			grew.byKind[kind] = n - before.byKind[kind]
		}
	}
	return grew
}

// ledgerCase is a run of operations on a player of its own with 100 USD,
// and what the ledger's metrics gain by it.
type ledgerCase struct {
	name      string
	act       func(t *testing.T, f *fixture, settler *app.Settler, player uuid.UUID)
	wantKinds map[string]float64
	wantHolds uint64
}

func checkLedgerMetrics(t *testing.T, cases []ledgerCase) {
	t.Helper()
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			settler := f.newSettler()
			player := uuid.Must(uuid.NewV7())
			f.setPlayer(player, 1, playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE, "", false)
			f.deposit(player, "USD", "100")

			before := f.ledgerCounts()
			tt.act(t, f, settler, player)
			got := f.ledgerCounts().added(before)

			if !maps.Equal(got.byKind, tt.wantKinds) {
				t.Errorf("ledger_tx_total grew by %v, want %v", got.byKind, tt.wantKinds)
			}
			if got.holds != tt.wantHolds {
				t.Errorf("wallet_hold_duration_seconds observed %d holds, want %d", got.holds, tt.wantHolds)
			}
		})
	}
}

// The ledger's operations are counted once their transaction commits, by
// kind, and a repeat is not counted again; a transaction cut short counts
// nothing.
func TestLedgerMetrics_committed(t *testing.T) {
	cut := errors.New("the transaction is cut")
	checkLedgerMetrics(t, []ledgerCase{
		{
			name: "a deposit",
			act: func(_ *testing.T, f *fixture, _ *app.Settler, player uuid.UUID) {
				f.deposit(player, "USD", "5")
			},
			wantKinds: map[string]float64{"deposit": 1},
		},
		{
			name: "a bet and its repeat",
			act: func(t *testing.T, f *fixture, _ *app.Settler, player uuid.UUID) {
				req := f.request()
				req.PlayerId = player.String()
				for range 2 {
					if response, err := f.place(req); err != nil || response.GetAccepted() == nil {
						t.Fatalf("PlaceBet = %v, %v; want the bet accepted", response, err)
					}
				}
			},
			wantKinds: map[string]float64{"hold": 1},
		},
		{
			name: "a bet whose transaction is cut after its hold",
			act: func(t *testing.T, f *fixture, _ *app.Settler, player uuid.UUID) {
				f.wallet.SetAfterWrite(func(_ context.Context, step string) error {
					if step == app.StepAnswer {
						return cut
					}
					return nil
				})
				defer f.wallet.SetAfterWrite(nil)
				req := f.request()
				req.PlayerId = player.String()
				if _, err := f.place(req); err == nil {
					t.Fatal("PlaceBet succeeded, want the cut transaction to fail it")
				}
			},
			wantKinds: map[string]float64{},
		},
		{
			name: "a deposit repeated under its key",
			act: func(t *testing.T, f *fixture, _ *app.Settler, player uuid.UUID) {
				deposit := &walletv1.DepositRequest{
					BrandId: f.brand.String(), PlayerId: player.String(),
					IdempotencyKey: uuid.Must(uuid.NewV7()).String(), Amount: "5", Currency: "USD",
				}
				for range 2 {
					if _, err := f.client.Deposit(f.ctx, deposit); err != nil {
						t.Fatal(err)
					}
				}
			},
			wantKinds: map[string]float64{"deposit": 1},
		},
	})
}

// A release, a loss or a win, by the feed or by hand, observes how long the
// stake was held, once; a resettlement holds nothing.
func TestLedgerMetrics_closesHold(t *testing.T) {
	checkLedgerMetrics(t, []ledgerCase{
		{
			name: "a lost bet",
			act: func(t *testing.T, f *fixture, settler *app.Settler, player uuid.UUID) {
				bet := f.placeAt(player, "10", "2.5")
				if err := settler.Apply(f.ctx, f.settledEvent(bet, player, 1, commonv1.Outcome_OUTCOME_LOSE, "0")); err != nil {
					t.Fatal(err)
				}
			},
			wantKinds: map[string]float64{"hold": 1, "loss": 1},
			wantHolds: 1,
		},
		{
			name: "a won bet, then a repeat of its result and a newer one",
			act: func(t *testing.T, f *fixture, settler *app.Settler, player uuid.UUID) {
				bet := f.placeAt(player, "10", "2.5")
				won := f.settledEvent(bet, player, 1, commonv1.Outcome_OUTCOME_WIN, "25")
				for _, event := range []*settlementv1.BetSettled{won, won, f.settledEvent(bet, player, 2, commonv1.Outcome_OUTCOME_LOSE, "0")} {
					if err := settler.Apply(f.ctx, event); err != nil {
						t.Fatal(err)
					}
				}
			},
			wantKinds: map[string]float64{"hold": 1, "win": 1, "resettlement": 1},
			wantHolds: 1,
		},
		{
			name: "a voided bet and its repeat",
			act: func(t *testing.T, f *fixture, _ *app.Settler, player uuid.UUID) {
				bet := f.placeAt(player, "10", "2.5")
				for range 2 {
					if _, err := f.client.VoidBet(f.ctx, &walletv1.VoidBetRequest{BrandId: f.brand.String(), BetId: bet.String()}); err != nil {
						t.Fatal(err)
					}
				}
			},
			wantKinds: map[string]float64{"hold": 1, "release": 1},
			wantHolds: 1,
		},
		{
			name: "a bet settled by hand, and again",
			act: func(t *testing.T, f *fixture, _ *app.Settler, player uuid.UUID) {
				bet := f.placeAt(player, "10", "2.5")
				for range 2 {
					if _, err := f.settleByHand(bet, commonv1.Outcome_OUTCOME_WIN); err != nil {
						t.Fatal(err)
					}
				}
			},
			wantKinds: map[string]float64{"hold": 1, "win": 1},
			wantHolds: 1,
		},
		{
			name: "a settled bet settled by hand",
			act: func(t *testing.T, f *fixture, settler *app.Settler, player uuid.UUID) {
				bet := f.placeAt(player, "10", "2.5")
				if err := settler.Apply(f.ctx, f.settledEvent(bet, player, 1, commonv1.Outcome_OUTCOME_LOSE, "0")); err != nil {
					t.Fatal(err)
				}
				if _, err := f.settleByHand(bet, commonv1.Outcome_OUTCOME_WIN); err != nil {
					t.Fatal(err)
				}
			},
			wantKinds: map[string]float64{"hold": 1, "loss": 1, "resettlement": 1},
			wantHolds: 1,
		},
	})
}
