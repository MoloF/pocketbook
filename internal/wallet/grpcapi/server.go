// Package grpcapi serves wallet-service's gRPC API, WalletService, which
// only BFF calls. It is the transport layer: it reads a request into a
// scenario's command, refusing what it cannot read with INVALID_ARGUMENT
// before anything is written, and turns a scenario's error into a code. It
// never reaches the database itself.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/grpcx"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Server is WalletService over the scenarios of app.
type Server struct {
	walletv1.UnimplementedWalletServiceServer

	// cfg is the scenarios' configuration: requests are read against its
	// currencies and bounds.
	cfg    app.Config
	wallet *app.Wallet
	logger *slog.Logger
}

// NewServer returns the API over the scenarios, reading requests by their
// configuration.
func NewServer(wallet *app.Wallet, logger *slog.Logger) *Server {
	return &Server{cfg: wallet.Config(), wallet: wallet, logger: logger}
}

// The reasons of the refusals a client tells apart, in their status's
// ErrorInfo: BFF answers them 409 with the reason as the code.
const (
	// ReasonStaleVersion: UpdateBrand from a version that is not the
	// current one.
	ReasonStaleVersion = "STALE_VERSION"
	// ReasonDomainTaken: UpdateBrand with a domain another brand has.
	ReasonDomainTaken = "DOMAIN_TAKEN"
	// ReasonBetVoided: SettleBetManually of a voided bet.
	ReasonBetVoided = "BET_VOIDED"
	// ReasonAlreadySettledManually: SettleBetManually of a bet settled by
	// hand with another outcome.
	ReasonAlreadySettledManually = "ALREADY_SETTLED_MANUALLY"
	// errorDomain is the ErrorInfo's domain.
	errorDomain = "wallet.pocketbook"
)

// failure turns a scenario's error into the status the caller gets; what is
// not a known answer is a failure on the service's side. A request that
// cannot be read is answered where it is read.
func (s *Server) failure(ctx context.Context, method string, err error) error {
	var argument *betting.ArgumentError
	switch {
	case errors.As(err, &argument):
		return status.Error(codes.InvalidArgument, argument.Reason)
	case errors.Is(err, app.ErrNotReady):
		return status.Error(codes.Unavailable, "the service is still reading the line: try again")
	case errors.Is(err, app.ErrKeyReused):
		return status.Error(codes.FailedPrecondition, "IDEMPOTENCY_KEY_REUSED: the idempotency key was used for another request")
	case errors.Is(err, app.ErrKeyBusy):
		return status.Error(codes.Aborted, "a request with this idempotency key is still running: try again")
	case errors.Is(err, betting.ErrNoSuchBet):
		return status.Error(codes.NotFound, "no such bet")
	case errors.Is(err, betting.ErrNoSuchBrand):
		return status.Error(codes.NotFound, "no brand has this domain")
	case errors.Is(err, betting.ErrBetVoided):
		return grpcx.Refusal(codes.FailedPrecondition, errorDomain, ReasonBetVoided, "the bet is voided and is not settled any more")
	case errors.Is(err, betting.ErrSettledByHandElse):
		return grpcx.Refusal(codes.FailedPrecondition, errorDomain, ReasonAlreadySettledManually, "the bet is settled by hand with another outcome")
	case errors.Is(err, betting.ErrStaleVersion):
		return grpcx.Refusal(codes.Aborted, errorDomain, ReasonStaleVersion, "the settings of the brand have another version now: read them again")
	case errors.Is(err, betting.ErrDomainTaken):
		return grpcx.Refusal(codes.AlreadyExists, errorDomain, ReasonDomainTaken, "another brand has this domain")
	}
	return s.internal(ctx, method, err)
}

// internal is the answer to a request that failed on the service's side.
// The cause is logged, not sent: a database error may name what the client
// has no business to know. A request whose context ended, by its deadline
// or its caller, gets that code and no log line.
func (s *Server) internal(ctx context.Context, method string, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	s.logger.ErrorContext(ctx, "request failed", "method", method, "error", err.Error())
	return status.Error(codes.Internal, "the request failed, try again")
}

// invalid is the answer to a request that cannot be read.
func invalid(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}

// parsePlayer reads the brand and the player most requests name.
func parsePlayer(brand, player string) (ids.BrandID, ids.PlayerID, error) {
	brandID, err := parseID("brand_id", brand)
	if err != nil {
		return ids.BrandID{}, ids.PlayerID{}, err
	}
	playerID, err := parseID("player_id", player)
	if err != nil {
		return ids.BrandID{}, ids.PlayerID{}, err
	}
	return ids.BrandID{UUID: brandID}, ids.PlayerID{UUID: playerID}, nil
}

// parseOptionalPlayer reads a player that may be unset: nil is BFF acting
// for a member of the brand's staff.
func parseOptionalPlayer(player string) (*ids.PlayerID, error) {
	if player == "" {
		return nil, nil
	}
	id, err := parseID("player_id", player)
	if err != nil {
		return nil, err
	}
	return &ids.PlayerID{UUID: id}, nil
}

// parseID reads an identifier: a UUID that is not the zero one.
func parseID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, invalid("%s %q is not a UUID", field, value)
	}
	return id, nil
}

// parseCurrency reads a currency the service takes.
func (s *Server) parseCurrency(code string) (money.Currency, error) {
	currency, err := money.ParseCurrency(code)
	if err != nil || !slices.Contains(s.cfg.Currencies, currency) {
		taken := make([]string, len(s.cfg.Currencies))
		for i, c := range s.cfg.Currencies {
			taken[i] = c.String()
		}
		return money.Currency{}, invalid("currency %q is not one of %s", code, strings.Join(taken, ", "))
	}
	return currency, nil
}

// maxClientKeyLength is the longest idempotency key a client may send, in
// bytes: what the keys of the API and bet.bets take.
const maxClientKeyLength = 255

// parseKey reads a client's idempotency key.
func parseKey(key string) (string, error) {
	if key == "" || len(key) > maxClientKeyLength || !betting.Storable(key) {
		return "", invalid("idempotency_key must be 1 to %d bytes of text", maxClientKeyLength)
	}
	return key, nil
}

// The size of a page: what a request that names none gets, and the most any
// request gets.
const (
	defaultPageSize = 20
	maxPageSize     = 100
)

func pageSizeOf(requested int32) (int32, error) {
	switch {
	case requested < 0:
		return 0, invalid("page_size %d is negative", requested)
	case requested == 0:
		return defaultPageSize, nil
	default:
		return min(requested, maxPageSize), nil
	}
}
