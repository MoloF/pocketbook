package ledger

import (
	"testing"

	"github.com/google/uuid"
)

// accountState is an account of the brand of a test as the table keeps it.
type accountState struct {
	version int64
	house   bool
}

// accounts reads every account of the brand of the player.
func (p *player) accounts() map[int64]accountState {
	p.t.Helper()
	rows, err := p.pool.Query(p.ctx, `SELECT id, version, owner_id = $2 FROM wallet.accounts WHERE brand_id = $1`, p.brandID, houseOwnerID)
	if err != nil {
		p.t.Fatal(err)
	}
	defer rows.Close()
	found := map[int64]accountState{}
	for rows.Next() {
		var id int64
		var state accountState
		if err := rows.Scan(&id, &state.version, &state.house); err != nil {
			p.t.Fatal(err)
		}
		found[id] = state
	}
	if err := rows.Err(); err != nil {
		p.t.Fatal(err)
	}
	return found
}

// entriesOn counts the entries of an operation on every account it touched:
// one entry is one debit or one credit of the account.
func (p *player) entriesOn(op Operation) map[int64]int64 {
	p.t.Helper()
	rows, err := p.pool.Query(p.ctx, `SELECT account_id, count(*) FROM wallet.ledger_entries WHERE tx_id = $1 GROUP BY account_id`, op.ID)
	if err != nil {
		p.t.Fatal(err)
	}
	defer rows.Close()
	found := map[int64]int64{}
	for rows.Next() {
		var id, count int64
		if err := rows.Scan(&id, &count); err != nil {
			p.t.Fatal(err)
		}
		found[id] = count
	}
	if err := rows.Err(); err != nil {
		p.t.Fatal(err)
	}
	return found
}

// Every debit and every credit of the balance of an account raises its
// version by exactly one, and a house account, which keeps no balance,
// keeps version 0: the version of a balance that BalanceChanged carries
// grows with every change of the cash or the hold and never goes back. The
// six operations run in turn, a resettlement that runs the cash dry and puts
// the rest on the debt among them; after each, the version of every account
// has grown by the number of its entries in the operation.
func TestEveryChangeOfABalanceRaisesItsVersionByOne(t *testing.T) {
	p := newPlayer(t, 4)
	released, lost, won, held := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	steps := []struct {
		name string
		call call
	}{
		{"deposit", p.deposit("100", "version-deposit")},
		{"hold of a bet released later", p.hold(released, "30")},
		{"release", p.release(released, "30")},
		{"hold of a bet lost later", p.hold(lost, "40")},
		{"loss", p.lose(lost, 1, "40")},
		{"hold of a bet won later", p.hold(won, "20")},
		{"win", p.win(won, 1, "20", "50")},
		{"hold that leaves the cash nearly empty", p.hold(held, "85")},
		{"resettlement that takes back more than the cash holds", p.resettle(won, 2, "0")},
	}
	before := p.accounts()
	for _, step := range steps {
		op := p.do(step.call)
		after := p.accounts()
		entries := p.entriesOn(op)
		for id, state := range after {
			want := before[id].version + entries[id]
			if state.house {
				want = 0
			}
			if state.version != want {
				t.Errorf("%s: account %d (house: %v) has version %d, want %d: %d before and %d entries of the operation",
					step.name, id, state.house, state.version, want, before[id].version, entries[id])
			}
		}
		before = after
	}
	// The resettlement took the rest from the debt: the debt account was
	// there to be counted.
	if len(before) != 5 {
		t.Errorf("%d accounts of the brand, want cash, hold and debt of the player and the two house accounts of deposits and bets: %v", len(before), before)
	}
}
