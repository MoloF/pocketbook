package betting

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// Deposit tops up the cash of the player in a currency: a test top-up of
// the dev profile. The key of the request, the operation of the ledger, its
// BalanceChanged and the answer are written by one transaction, as for a
// bet: a repeat with the same key gets the answer of the first request and
// moves no money; the same key with another amount or currency is
// FAILED_PRECONDITION, and a request while the first one with the key runs
// is ABORTED. The keys of deposits have a scope of their own: the key a
// client used for a bet is another key here.
func (s *Server) Deposit(ctx context.Context, req *walletv1.DepositRequest) (*walletv1.DepositResponse, error) {
	brandID, playerID, err := parsePlayer(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	clientKey, err := parseKey(req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	currency, err := s.parseCurrency(req.GetCurrency())
	if err != nil {
		return nil, err
	}
	amount, err := money.Parse(req.GetAmount())
	if err != nil || amount.Sign() <= 0 {
		return nil, invalid("amount %q is not a positive decimal number", req.GetAmount())
	}
	key := idem.Key{Scope: "deposit:" + brandID.String() + ":" + playerID.String(), Value: clientKey}

	var answer []byte
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		answer, _, err = s.keys.Run(ctx, tx, key, idem.HashOf(amount.String(), currency), func(ctx context.Context) ([]byte, error) {
			// The currency of the brand, as for a bet: enabled, and the
			// amount within its decimals. Its bounds are those of a stake
			// and do not bound a deposit.
			if _, err := s.currencyRuleOf(ctx, tx, brandID, currency, amount); err != nil {
				return nil, err
			}
			op, err := ledger.Deposit(ctx, tx, ledger.DepositParams{
				BrandID:  brandID,
				PlayerID: playerID,
				Currency: currency,
				Amount:   amount,
				// The key of the ledger names the brand and the player: the
				// same key of two players is two deposits.
				IdempotencyKey: brandID.String() + ":" + playerID.String() + ":" + clientKey,
			})
			if errors.Is(err, ledger.ErrKeyReused) {
				return nil, errKeyUsedUp
			}
			if err != nil {
				return nil, err
			}
			if op.Repeated {
				// The ledger has the deposit and the key of the API has run
				// out: the key is used up for good, as the key of a bet is.
				return nil, errKeyUsedUp
			}
			// The cash account is locked by the credit: the event is written
			// under the lock the events of the player keep their order by.
			balance, err := ledger.BalanceOf(ctx, tx, brandID, playerID, currency)
			if err != nil {
				return nil, err
			}
			changed, err := s.balanceChanged(brandID, playerID, balance, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_DEPOSIT)
			if err != nil {
				return nil, err
			}
			if err := outbox.Add(ctx, tx, changed); err != nil {
				return nil, err
			}
			return proto.Marshal(&walletv1.DepositResponse{Balance: balanceProto(balance)})
		})
		return err
	})
	switch {
	case errors.Is(err, idem.ErrKeyReused), errors.Is(err, errKeyUsedUp):
		return nil, status.Error(codes.FailedPrecondition, "IDEMPOTENCY_KEY_REUSED: the idempotency key was used for another request")
	case errors.Is(err, idem.ErrBusy):
		return nil, status.Error(codes.Aborted, "a request with this idempotency key is still running: try again")
	case isStatus(err):
		return nil, err
	case err != nil:
		return nil, s.internal(ctx, "Deposit", err)
	}
	response := &walletv1.DepositResponse{}
	if err := proto.Unmarshal(answer, response); err != nil {
		return nil, s.internal(ctx, "Deposit", fmt.Errorf("read the stored answer: %w", err))
	}
	return response, nil
}
