package load

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
)

// The voids of a run: of every voidEvery bets accepted, one is voided by a
// member of staff with the role finance as soon as it is accepted, before
// its result comes, and another once its settlement is applied. The run then
// has both hold releases and void operations of the ledger, in a share of
// the bets every profile reaches within its first few hundred. Two
// more of every voidEvery are settled by hand by the same member of staff,
// the same way: one as soon as it is accepted, a first settlement by hand
// whose result of the feed is skipped when it comes, and one once its
// settlement is applied, a resettlement by hand.
const (
	voidEvery = 100
	// voidBefore and voidAfter are the places in voidEvery of the two.
	voidBefore = voidEvery / 2
	voidAfter  = 0
	// manualBefore and manualAfter are the places of the settlements by
	// hand.
	manualBefore = voidEvery / 4
	manualAfter  = 3 * voidEvery / 4
	// voidTick is how often the voids look for new bets and for the
	// settlements of the bets they wait for.
	voidTick = 500 * time.Millisecond
)

// voids voids bets of the run through BFF while the run lasts.
type voids struct {
	api    walletv1.WalletServiceClient
	brand  string
	tally  *betTally
	events *eventWatch

	// counted is how many accepted bets the voids have looked at; waiting
	// are the bets to void once their settlement is applied, and
	// waitingManual those to settle by hand then.
	counted       int
	waiting       []string
	waitingManual []string

	mu         sync.Mutex
	made       int
	errors     int
	firstError string
	// manual has the outcome of every bet settled by hand, once BFF
	// answered 200.
	manual map[string]commonv1.Outcome
}

// manualOutcomes are the outcomes the settlements by hand take in turn.
var manualOutcomes = []commonv1.Outcome{commonv1.Outcome_OUTCOME_WIN, commonv1.Outcome_OUTCOME_LOSE, commonv1.Outcome_OUTCOME_VOID}

// run voids until ctx is cancelled.
func (v *voids) run(ctx context.Context) {
	ticker := time.NewTicker(voidTick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		for _, betID := range v.tally.acceptedSince(v.counted) {
			v.counted++
			switch v.counted % voidEvery {
			case voidBefore:
				v.void(ctx, betID)
			case voidAfter:
				v.waiting = append(v.waiting, betID)
			case manualBefore:
				v.settle(ctx, betID)
			case manualAfter:
				v.waitingManual = append(v.waitingManual, betID)
			}
		}
		v.waiting = slices.DeleteFunc(v.waiting, func(betID string) bool {
			if !v.events.isSettled(betID) {
				return false
			}
			v.void(ctx, betID)
			return true
		})
		v.waitingManual = slices.DeleteFunc(v.waitingManual, func(betID string) bool {
			if !v.events.isSettled(betID) {
				return false
			}
			v.settle(ctx, betID)
			return true
		})
	}
}

// settle settles one bet by hand within harness.HangAfter with the next
// outcome of manualOutcomes, and counts what it got.
func (v *voids) settle(ctx context.Context, betID string) {
	v.mu.Lock()
	outcome := manualOutcomes[len(v.manual)%len(manualOutcomes)]
	v.mu.Unlock()
	callCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	_, err := v.api.SettleBetManually(callCtx, &walletv1.SettleBetManuallyRequest{BrandId: v.brand, BetId: betID, Outcome: outcome})
	if ctx.Err() != nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err != nil {
		v.errors++
		if v.firstError == "" {
			v.firstError = fmt.Sprintf("SettleBetManually %s: %v", betID, err)
		}
		return
	}
	if v.manual == nil {
		v.manual = map[string]commonv1.Outcome{}
	}
	v.manual[betID] = outcome
	v.made++
}

// void voids one bet within harness.HangAfter and counts what it got.
func (v *voids) void(ctx context.Context, betID string) {
	callCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	_, err := v.api.VoidBet(callCtx, &walletv1.VoidBetRequest{BrandId: v.brand, BetId: betID})
	if ctx.Err() != nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err != nil {
		v.errors++
		if v.firstError == "" {
			v.firstError = fmt.Sprintf("VoidBet %s: %v", betID, err)
		}
		return
	}
	v.made++
}

// settledByHand returns the bets settled by hand so far, with their
// outcomes.
func (v *voids) settledByHand() map[string]commonv1.Outcome {
	v.mu.Lock()
	defer v.mu.Unlock()
	return maps.Clone(v.manual)
}

// failures are the voids that failed.
func (v *voids) failures() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.errors == 0 {
		return nil
	}
	return []string{fmt.Sprintf("%d of %d voids and settlements by hand through BFF failed, the first: %s", v.errors, v.errors+v.made, v.firstError)}
}
