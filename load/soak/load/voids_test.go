package load

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// fakeVoids is the API the voids call: it answers every VoidBet and notes
// the bets.
type fakeVoids struct {
	walletv1.WalletServiceClient
	mu      sync.Mutex
	voided  []string
	byHand  []string
	outcome []commonv1.Outcome
}

func (f *fakeVoids) SettleBetManually(_ context.Context, in *walletv1.SettleBetManuallyRequest, _ ...grpc.CallOption) (*walletv1.SettleBetManuallyResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byHand = append(f.byHand, in.GetBetId())
	f.outcome = append(f.outcome, in.GetOutcome())
	return &walletv1.SettleBetManuallyResponse{}, nil
}

func (f *fakeVoids) settledByHand() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.byHand...)
}

func (f *fakeVoids) VoidBet(_ context.Context, in *walletv1.VoidBetRequest, _ ...grpc.CallOption) (*walletv1.VoidBetResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.voided = append(f.voided, in.GetBetId())
	return &walletv1.VoidBetResponse{}, nil
}

func (f *fakeVoids) bets() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.voided...)
}

func betName(i int) string {
	return fmt.Sprintf("bet-%03d", i)
}

// Of every hundred bets accepted, the fiftieth is voided at once and the
// hundredth once its settlement is applied, and not before; the
// twenty-fifth is settled by hand at once and the seventy-fifth once its
// settlement is applied, the outcomes in turn.
func TestVoids_beforeAndAfter(t *testing.T) {
	tally := newBetTally()
	tally.mu.Lock()
	for i := 1; i <= 2*voidEvery; i++ {
		tally.betIDs = append(tally.betIDs, betName(i))
	}
	tally.mu.Unlock()
	events := &eventWatch{settled: map[string]bool{}}
	api := &fakeVoids{}
	v := &voids{api: api, brand: "brand", tally: tally, events: events}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		v.run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitFor := func(bets func() []string, want []string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !reflect.DeepEqual(bets(), want) {
			if time.Now().After(deadline) {
				t.Fatalf("the bets are %v, want %v", bets(), want)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitFor(api.bets, []string{betName(50), betName(150)})
	waitFor(api.settledByHand, []string{betName(25), betName(125)})

	events.mu.Lock()
	events.settled[betName(100)] = true
	events.settled[betName(75)] = true
	events.mu.Unlock()
	waitFor(api.bets, []string{betName(50), betName(150), betName(100)})
	waitFor(api.settledByHand, []string{betName(25), betName(125), betName(75)})
	if got := v.failures(); got != nil {
		t.Errorf("failures = %v, want none", got)
	}
	want := map[string]commonv1.Outcome{betName(25): win, betName(125): lose, betName(75): void}
	if got := v.settledByHand(); !reflect.DeepEqual(got, want) {
		t.Errorf("the outcomes by hand are %v, want %v", got, want)
	}
}
