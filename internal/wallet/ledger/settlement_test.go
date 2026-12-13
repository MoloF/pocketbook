package ledger

import (
	"testing"

	"github.com/google/uuid"
)

// uniqueViolation is the SQLSTATE of a row that a unique index does not let
// in.
const uniqueViolation = "23505"

// Lose, Win and Resettle move money the way the table of MEC-LEDGER says.
// Every case starts with 100 in cash and a stake of 10 on hold.
func TestSettlementMovesMoney(t *testing.T) {
	tests := []struct {
		name string
		// settle makes the calls of the case for the bet.
		settle func(p *player, betID uuid.UUID)
		// What the player and the house account of bets hold afterwards.
		cash, hold, debt, house string
		// Operations and entries the case adds to the deposit and the hold.
		operations, entries int
	}{
		{
			name:   "loss: the stake goes to the house",
			settle: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			cash:   "90", hold: "0", debt: "0", house: "10",
			operations: 1, entries: 2,
		},
		{
			name:   "win: the stake goes to the house, the payout comes from it",
			settle: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			cash:   "115", hold: "0", debt: "0", house: "-15",
			operations: 1, entries: 4,
		},
		{
			name: "resettlement up: the house pays the difference",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "40"))
			},
			cash: "130", hold: "0", debt: "0", house: "-30",
			operations: 2, entries: 6,
		},
		{
			name: "resettlement down: the house takes the difference back",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "5.5"))
			},
			cash: "95.5", hold: "0", debt: "0", house: "4.5",
			operations: 2, entries: 6,
		},
		{
			name: "a lost bet wins after all",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.lose(betID, 1, "10"))
				p.do(p.resettle(betID, 2, "25"))
			},
			cash: "115", hold: "0", debt: "0", house: "-15",
			operations: 2, entries: 4,
		},
		{
			name: "a won bet loses after all",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "0"))
			},
			cash: "90", hold: "0", debt: "0", house: "10",
			operations: 2, entries: 6,
		},
		{
			name: "a settled bet is voided: the payout becomes the stake",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.lose(betID, 1, "10"))
				p.do(p.resettle(betID, 2, "10"))
			},
			cash: "100", hold: "0", debt: "0", house: "0",
			operations: 2, entries: 4,
		},
		{
			name: "three versions: each moves the difference to the one before",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "40"))
				p.do(p.resettle(betID, 3, "12"))
			},
			cash: "102", hold: "0", debt: "0", house: "-2",
			operations: 3, entries: 8,
		},
		{
			name: "a new version with the same payout: an operation without entries",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "25"))
			},
			cash: "115", hold: "0", debt: "0", house: "-15",
			operations: 2, entries: 4,
		},
		{
			// 115 in cash after the win, 110 of it held for the next bet:
			// the resettlement finds 5 and has 25 to take back.
			name: "the winnings are spent: the cash gives what it has, the rest is debt",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.hold(uuid.Must(uuid.NewV7()), "110"))
				p.do(p.resettle(betID, 2, "0"))
			},
			cash: "0", hold: "110", debt: "-20", house: "10",
			operations: 3, entries: 10,
		},
		{
			name: "the cash is empty: all of it is debt",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.hold(uuid.Must(uuid.NewV7()), "115"))
				p.do(p.resettle(betID, 2, "0"))
			},
			cash: "0", hold: "115", debt: "-25", house: "10",
			operations: 3, entries: 8,
		},
		{
			// The debt is not paid off by what comes later: the payout of
			// version 3 goes to the cash.
			name: "a payout after a debt goes to the cash, the debt stays",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.hold(uuid.Must(uuid.NewV7()), "115"))
				p.do(p.resettle(betID, 2, "0"))
				p.do(p.resettle(betID, 3, "25"))
			},
			cash: "25", hold: "115", debt: "-25", house: "-15",
			operations: 4, entries: 10,
		},
		{
			// Version 3 takes back from a bet that has a debt already:
			// what the bet has paid counts the debt in.
			name: "a second resettlement down adds to the debt",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.hold(uuid.Must(uuid.NewV7()), "115"))
				p.do(p.resettle(betID, 2, "20"))
				p.do(p.resettle(betID, 3, "0"))
			},
			cash: "0", hold: "115", debt: "-25", house: "10",
			operations: 4, entries: 10,
		},
		{
			// DEC-100136: the void of a settled bet moves the difference
			// between the stake and what the bet has paid.
			name: "void after a win: the winnings above the stake go back",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.void(betID))
			},
			cash: "100", hold: "0", debt: "0", house: "0",
			operations: 2, entries: 6,
		},
		{
			name: "void after a loss: the stake comes back",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.lose(betID, 1, "10"))
				p.do(p.void(betID))
			},
			cash: "100", hold: "0", debt: "0", house: "0",
			operations: 2, entries: 4,
		},
		{
			name: "void after resettlements: the difference to the last of them",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "0"))
				p.do(p.resettle(betID, 3, "40"))
				p.do(p.void(betID))
			},
			cash: "100", hold: "0", debt: "0", house: "0",
			operations: 4, entries: 10,
		},
		{
			name: "void of a bet that paid its stake: an operation without entries",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "10"))
				p.do(p.void(betID))
			},
			cash: "100", hold: "0", debt: "0", house: "0",
			operations: 2, entries: 4,
		},
		{
			name: "void after spent winnings: the cash gives what it has, the rest is debt",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.hold(uuid.Must(uuid.NewV7()), "110"))
				p.do(p.void(betID))
			},
			cash: "0", hold: "110", debt: "-10", house: "0",
			operations: 3, entries: 10,
		},
		{
			name: "a repeated void moves nothing",
			settle: func(p *player, betID uuid.UUID) {
				p.do(p.lose(betID, 1, "10"))
				first := p.do(p.void(betID))
				again, err := commit(p.ctx, p.pool, p.void(betID))
				if err != nil || !again.Repeated || again.ID != first.ID || again.BalanceMoved {
					p.t.Errorf("the second void = %+v, %v; want the first operation %s as a repeat that moved nothing", again, err, first.ID)
				}
			},
			cash: "100", hold: "0", debt: "0", house: "0",
			operations: 2, entries: 4,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPlayer(t, 2)
			betID := uuid.Must(uuid.NewV7())
			p.do(p.deposit("100", "hundred"))
			p.do(p.hold(betID, "10"))

			tt.settle(p, betID)

			p.wantBalances(tt.cash, tt.hold, tt.debt)
			p.wantHouse(accountHouseBets, tt.house)
			p.wantRows(2+tt.operations, 4+tt.entries)
			p.wantInvariants()
		})
	}
}

// The states a bet must never be in, and what the ledger answers to the call
// that would bring it there. Every case starts with 100 in cash and two bets
// of 10 on hold, so the hold account has money for a second, wrong
// operation: it is the unique indexes that stop it, not an empty account.
func TestWrongStatesAreRefused(t *testing.T) {
	tests := []struct {
		name string
		// before makes the calls that bring the bet to its state.
		before func(p *player, betID uuid.UUID)
		// wrong is the call that must be refused, with the error want.
		wrong func(p *player, betID uuid.UUID) call
		want  error
	}{
		{
			name:   "a second hold of the bet with another amount",
			before: func(p *player, betID uuid.UUID) {},
			wrong:  func(p *player, betID uuid.UUID) call { return p.hold(betID, "11") },
			want:   ErrKeyReused,
		},
		{
			name:   "a void of a bet that is not settled",
			before: func(p *player, betID uuid.UUID) {},
			wrong:  func(p *player, betID uuid.UUID) call { return p.void(betID) },
			want:   ErrNotSettled,
		},
		{
			name:   "a void of a bet that was released",
			before: func(p *player, betID uuid.UUID) { p.do(p.release(betID, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.void(betID) },
			want:   ErrNotSettled,
		},
		{
			name:   "a void in another currency",
			before: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return inUSD(p).void(betID) },
			want:   ErrNotSettled,
		},
		{
			name:   "a release after a loss",
			before: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.release(betID, "10") },
			want:   ErrHoldClosed,
		},
		{
			name:   "a release after a win",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.release(betID, "10") },
			want:   ErrHoldClosed,
		},
		{
			name:   "a loss after a release",
			before: func(p *player, betID uuid.UUID) { p.do(p.release(betID, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.lose(betID, 1, "10") },
			want:   ErrHoldClosed,
		},
		{
			name:   "a win after a release",
			before: func(p *player, betID uuid.UUID) { p.do(p.release(betID, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.win(betID, 1, "10", "25") },
			want:   ErrHoldClosed,
		},
		{
			name:   "a loss after a win, by a newer version",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.lose(betID, 2, "10") },
			want:   ErrHoldClosed,
		},
		{
			name:   "a win after a loss, by a newer version",
			before: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.win(betID, 2, "10", "25") },
			want:   ErrHoldClosed,
		},
		{
			name:   "a second loss, by a newer version",
			before: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.lose(betID, 2, "10") },
			want:   ErrHoldClosed,
		},
		{
			name:   "a win by the version the bet lost by",
			before: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.win(betID, 1, "10", "25") },
			want:   ErrKeyReused,
		},
		{
			name:   "a loss by the version the bet won by",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.lose(betID, 1, "10") },
			want:   ErrKeyReused,
		},
		{
			name:   "a win by the same version with another payout",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.win(betID, 1, "10", "26") },
			want:   ErrKeyReused,
		},
		{
			name:   "a loss by the same version with another stake",
			before: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.lose(betID, 1, "9") },
			want:   ErrNotHeld,
		},
		{
			name:   "a hold of the bet in another currency",
			before: func(p *player, betID uuid.UUID) {},
			wrong:  func(p *player, betID uuid.UUID) call { return inUSD(p).hold(betID, "10") },
			want:   ErrKeyReused,
		},
		{
			name:   "a release in another currency",
			before: func(p *player, betID uuid.UUID) {},
			wrong:  func(p *player, betID uuid.UUID) call { return inUSD(p).release(betID, "10") },
			want:   ErrNotHeld,
		},
		{
			name:   "a first settlement in another currency",
			before: func(p *player, betID uuid.UUID) {},
			wrong:  func(p *player, betID uuid.UUID) call { return inUSD(p).win(betID, 1, "10", "25") },
			want:   ErrNotHeld,
		},
		{
			name:   "the same settlement again in another currency",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong:  func(p *player, betID uuid.UUID) call { return inUSD(p).win(betID, 1, "10", "25") },
			want:   ErrNotHeld,
		},
		{
			name:   "a resettlement in another currency",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong:  func(p *player, betID uuid.UUID) call { return inUSD(p).resettle(betID, 2, "40") },
			want:   ErrNotSettled,
		},
		{
			name: "a resettlement by a used version in another currency",
			before: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "40"))
			},
			wrong: func(p *player, betID uuid.UUID) call { return inUSD(p).resettle(betID, 2, "70") },
			want:  ErrNotSettled,
		},
		{
			name:   "a resettlement by the version of the win",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.resettle(betID, 1, "40") },
			want:   ErrKeyReused,
		},
		{
			name:   "a resettlement by the version of the loss",
			before: func(p *player, betID uuid.UUID) { p.do(p.lose(betID, 1, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.resettle(betID, 1, "40") },
			want:   ErrKeyReused,
		},
		{
			name: "a loss by the version of a resettlement",
			before: func(p *player, betID uuid.UUID) {
				p.do(p.win(betID, 1, "10", "25"))
				p.do(p.resettle(betID, 2, "40"))
			},
			wrong: func(p *player, betID uuid.UUID) call { return p.lose(betID, 2, "10") },
			want:  ErrKeyReused,
		},
		{
			name:   "a resettlement of a bet that is only held",
			before: func(p *player, betID uuid.UUID) {},
			wrong:  func(p *player, betID uuid.UUID) call { return p.resettle(betID, 1, "25") },
			want:   ErrNotSettled,
		},
		{
			name:   "a resettlement of a released bet",
			before: func(p *player, betID uuid.UUID) { p.do(p.release(betID, "10")) },
			wrong:  func(p *player, betID uuid.UUID) call { return p.resettle(betID, 1, "25") },
			want:   ErrNotSettled,
		},
		{
			name:   "a resettlement for another player than the one whose stake was taken",
			before: func(p *player, betID uuid.UUID) { p.do(p.win(betID, 1, "10", "25")) },
			wrong: func(p *player, betID uuid.UUID) call {
				other := p.another()
				other.do(other.deposit("50", "top-up of the other player"))
				other.do(other.hold(uuid.Must(uuid.NewV7()), "5"))
				return other.resettle(betID, 2, "40")
			},
			want: ErrNotSettled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPlayer(t, 2)
			betID := uuid.Must(uuid.NewV7())
			p.do(p.deposit("100", "hundred"))
			p.do(p.hold(betID, "10"))
			p.do(p.hold(uuid.Must(uuid.NewV7()), "10"))
			tt.before(p, betID)
			wrong := tt.wrong(p, betID)
			cash, hold := p.balance(p.account(accountCash)), p.balance(p.account(accountHold))

			p.refused(wrong, tt.want)

			if got := p.balance(p.account(accountCash)); got.Cmp(cash) != 0 {
				t.Errorf("cash = %s after the refused call, want %s as before it", got, cash)
			}
			if got := p.balance(p.account(accountHold)); got.Cmp(hold) != 0 {
				t.Errorf("hold = %s after the refused call, want %s as before it", got, hold)
			}
			p.wantInvariants()
		})
	}
}

// inUSD returns the player of a case with money in a second currency: 50 in
// cash and 50 on hold in USD, so that a wrong call in USD finds accounts
// that could pay for it.
func inUSD(p *player) *player {
	usd := p.in("USD")
	usd.do(usd.deposit("100", "top-up in USD"))
	usd.do(usd.hold(uuid.Must(uuid.NewV7()), "50"))
	return usd
}

// A second settlement by the same version is not always refused: a
// resettlement that comes again is taken for a repeat even with another
// payout, because the first payout cannot be read back. It still moves
// nothing.
func TestResettlementByTheSameVersionMovesNothing(t *testing.T) {
	p := newPlayer(t, 2)
	betID := uuid.Must(uuid.NewV7())
	p.do(p.deposit("100", "hundred"))
	p.do(p.hold(betID, "10"))
	p.do(p.win(betID, 1, "10", "25"))
	first := p.do(p.resettle(betID, 2, "40"))

	p.repeated(p.resettle(betID, 2, "40"), first)
	p.repeated(p.resettle(betID, 2, "70"), first)
	p.repeated(p.resettle(betID, 2, "0"), first)

	p.wantBalances("130", "0", "0")
	p.wantInvariants()
}

// The same wrong states, written straight into the table under the role of
// the service, past the code of the ledger: the unique indexes refuse the
// rows whoever inserts them.
func TestDatabaseRefusesWrongRows(t *testing.T) {
	p := newPlayer(t, 2)
	released, lost, won := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	p.do(p.deposit("100", "hundred"))
	for _, betID := range []uuid.UUID{released, lost, won} {
		p.do(p.hold(betID, "10"))
	}
	p.do(p.release(released, "10"))
	p.do(p.lose(lost, 1, "10"))
	p.do(p.win(won, 1, "10", "25"))
	p.do(p.resettle(won, 2, "40"))
	before := p.rows()

	rows := []struct {
		name  string
		key   string
		kind  string
		betID uuid.UUID
	}{
		{name: "a second hold of a bet", key: "hold:" + won.String(), kind: "hold", betID: won},
		{name: "a second release of a bet", key: "release:" + released.String(), kind: "release", betID: released},
		{name: "a release under another key", key: "another key", kind: "release", betID: released},
		{name: "a release of a lost bet", key: "release:" + lost.String(), kind: "release", betID: lost},
		{name: "a release of a won bet", key: "release:" + won.String(), kind: "release", betID: won},
		{name: "a loss of a released bet", key: "settle:" + released.String() + ":1", kind: "loss", betID: released},
		{name: "a win of a released bet", key: "settle:" + released.String() + ":1", kind: "win", betID: released},
		{name: "a win of a lost bet by a newer version", key: "settle:" + lost.String() + ":2", kind: "win", betID: lost},
		{name: "a loss of a won bet by a newer version", key: "settle:" + won.String() + ":3", kind: "loss", betID: won},
		{name: "a win by the version the bet lost by", key: "settle:" + lost.String() + ":1", kind: "win", betID: lost},
		{name: "a resettlement by the version of the first settlement", key: "settle:" + won.String() + ":1", kind: "resettlement", betID: won},
		{name: "a second resettlement by one version", key: "settle:" + won.String() + ":2", kind: "resettlement", betID: won},
	}
	for _, tt := range rows {
		t.Run(tt.name, func(t *testing.T) {
			_, err := p.pool.Exec(p.ctx,
				`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind, bet_id) VALUES ($1, $2, $3, $4)`,
				uuid.Must(uuid.NewV7()), tt.key, tt.kind, tt.betID,
			)
			if sqlState(err) != uniqueViolation {
				t.Errorf("error = %v, want SQLSTATE %s: a unique index refuses the row", err, uniqueViolation)
			}
		})
	}
	if after := p.rows(); after != before {
		t.Errorf("the ledger holds %+v, want %+v as before the inserts", after, before)
	}

	// What the indexes allow: the rows a correct ledger writes next.
	allowed := []struct {
		name  string
		key   string
		kind  string
		betID uuid.UUID
	}{
		{name: "a resettlement by a new version", key: "settle:" + won.String() + ":3", kind: "resettlement", betID: won},
		{name: "a resettlement of a lost bet", key: "settle:" + lost.String() + ":2", kind: "resettlement", betID: lost},
		{name: "a hold of another bet", key: "hold:" + uuid.Must(uuid.NewV7()).String(), kind: "hold", betID: uuid.Must(uuid.NewV7())},
	}
	for _, tt := range allowed {
		t.Run(tt.name, func(t *testing.T) {
			_, err := p.pool.Exec(p.ctx,
				`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind, bet_id) VALUES ($1, $2, $3, $4)`,
				uuid.Must(uuid.NewV7()), tt.key, tt.kind, tt.betID,
			)
			if err != nil {
				t.Errorf("the row was refused: %v", err)
			}
		})
	}
}
