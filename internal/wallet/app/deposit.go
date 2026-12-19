package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// DepositRequest is a Deposit the transport could read.
type DepositRequest struct {
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	Key      string
	// Money is positive.
	Money money.Money
}

// hash tells this deposit from another one under the same key.
func (d DepositRequest) hash() idem.Hash {
	return idem.HashOf(d.Money.Amount().String(), d.Money.Currency().String())
}

// Deposit tops up the player's cash in a currency: a test top-up of the dev
// profile. One transaction writes the request's key, the ledger's operation,
// its BalanceChanged and the answer, as for a bet: a repeat gets the first
// request's answer and moves no money. The deposits' keys have a scope of
// their own, so the key a client used for a bet is another key here.
func (w *Wallet) Deposit(ctx context.Context, d DepositRequest) (*walletv1.DepositResponse, error) {
	key := idem.Key{Scope: "deposit:" + d.BrandID.String() + ":" + d.PlayerID.String(), Value: d.Key}
	var (
		answer []byte
		op     ledger.Operation
	)
	err := pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		answer, _, err = w.keys.Run(ctx, tx, key, d.hash(), func(ctx context.Context) ([]byte, error) {
			stored, made, err := w.deposit(ctx, tx, d)
			op = made
			return stored, err
		})
		return err
	})
	if err != nil {
		return nil, keyError(err)
	}
	w.ledger.committed(op)
	response := &walletv1.DepositResponse{}
	if err := proto.Unmarshal(answer, response); err != nil {
		return nil, fmt.Errorf("read the stored answer: %w", err)
	}
	return response, nil
}

// deposit moves the money in tx once the key is in, and returns the answer
// to store with the ledger's operation.
func (w *Wallet) deposit(ctx context.Context, tx pgx.Tx, d DepositRequest) ([]byte, ledger.Operation, error) {
	// The brand's currency is checked as for a bet: enabled, and the amount
	// within its decimals. Its bounds are a stake's and do not bound a
	// deposit.
	if _, err := w.stakeBounds(ctx, tx, d.BrandID, d.Money); err != nil {
		return nil, ledger.Operation{}, err
	}
	op, err := ledger.Deposit(ctx, tx, ledger.DepositParams{
		BrandID:  d.BrandID,
		PlayerID: d.PlayerID,
		Money:    d.Money,
		// The ledger's key names the brand and the player: the same key of
		// two players is two deposits.
		IdempotencyKey: d.BrandID.String() + ":" + d.PlayerID.String() + ":" + d.Key,
	})
	if errors.Is(err, ledger.ErrKeyReused) {
		return nil, ledger.Operation{}, errKeyUsedUp
	}
	if err != nil {
		return nil, ledger.Operation{}, err
	}
	// The ledger has the deposit while the key of the API has run out: the
	// key is used up for good, as a bet's key is.
	if op.Repeated {
		return nil, ledger.Operation{}, errKeyUsedUp
	}

	// The cash account is locked by the credit, so the event is written
	// under the lock that keeps a player's events in order.
	balance, err := ledger.BalanceOf(ctx, tx, d.BrandID, d.PlayerID, d.Money.Currency())
	if err != nil {
		return nil, ledger.Operation{}, err
	}
	changed, err := balanceChanged(w.cfg.Topics.Wallet, d.BrandID, d.PlayerID, balance, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_DEPOSIT)
	if err != nil {
		return nil, ledger.Operation{}, err
	}
	if err := outbox.Add(ctx, tx, changed); err != nil {
		return nil, ledger.Operation{}, err
	}
	answer, err := proto.Marshal(&walletv1.DepositResponse{Balance: BalanceProto(balance)})
	return answer, op, err
}
