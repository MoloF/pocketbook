// Package grpcapi serves player-service's gRPC API, PlayerService, which
// only BFF calls. It is the transport layer: it reads a request into a
// scenario's command, refusing what it cannot read before anything is
// sealed or written, and turns a scenario's error into a code. A refusal's
// text never quotes what the request carried, and the package never
// reaches the database itself.
package grpcapi

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/app"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/grpcx"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Server is PlayerService over the scenarios of app.
type Server struct {
	playerv1.UnimplementedPlayerServiceServer

	players *app.Players
	// currencies are those a registration is read against.
	currencies []money.Currency
}

// NewServer returns the API over the scenarios.
func NewServer(players *app.Players) *Server {
	return &Server{players: players, currencies: players.Config().Currencies}
}

// The reasons in a refusal's ErrorInfo: BFF tells two refusals of one code
// apart by them.
const (
	// ReasonPlayerExists: Register for a player that is registered.
	ReasonPlayerExists = "PLAYER_EXISTS"
	// ReasonEmailTaken: Register with an email another player of the brand
	// has.
	ReasonEmailTaken = "EMAIL_TAKEN"
	// ReasonPlayerErased: Register for a player that was erased.
	ReasonPlayerErased = "PLAYER_ERASED"
	// errorDomain is the ErrorInfo's domain.
	errorDomain = "player.pocketbook"
)

// failure turns a scenario's error into the status the caller gets. A
// failure of the database is UNAVAILABLE, which BFF answers 503 and a
// client may repeat. A status's text never holds what the request carried:
// the driver's error names the statement and the constraint, not the row's
// values, and the service's own failures name a step.
func failure(err error) error {
	switch {
	case errors.Is(err, app.ErrInternal):
		return internal(err)
	case errors.Is(err, profile.ErrNotFound):
		return notFound()
	case errors.Is(err, profile.ErrEmailTaken):
		return grpcx.Refusal(codes.AlreadyExists, errorDomain, ReasonEmailTaken, "another player of the brand has this email")
	case errors.Is(err, profile.ErrPlayerExists):
		return grpcx.Refusal(codes.AlreadyExists, errorDomain, ReasonPlayerExists, "the player is registered")
	case errors.Is(err, profile.ErrPlayerErased):
		return grpcx.Refusal(codes.FailedPrecondition, errorDomain, ReasonPlayerErased, "the player was erased")
	case errors.Is(err, profile.ErrLoginTaken):
		return status.Error(codes.AlreadyExists, "the user is the login of another player")
	case errors.Is(err, profile.ErrRegistering):
		return status.Error(codes.Unavailable, "the player is being registered, try again")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Unavailable, "player-service: the database: "+err.Error())
}

// internal is the status of a failure of the service itself: a key that does
// not open, a random source that fails. Its text names the step, never a
// value: BFF writes it to its log on a 5xx.
func internal(err error) error {
	return status.Error(codes.Internal, "player-service: "+err.Error())
}

// notFound is the one answer to every miss.
func notFound() error {
	return status.Error(codes.NotFound, "no such player")
}

// readIDs reads a request's brand and player: both are UUIDs, from the
// token BFF checked.
func readIDs(brand, player string) (ids.BrandID, ids.PlayerID, error) {
	brandID, err := readBrand(brand)
	if err != nil {
		return ids.BrandID{}, ids.PlayerID{}, err
	}
	playerID, err := uuid.Parse(player)
	if err != nil || playerID == uuid.Nil {
		return ids.BrandID{}, ids.PlayerID{}, status.Error(codes.InvalidArgument, "player_id: not a UUID")
	}
	return brandID, ids.PlayerID{UUID: playerID}, nil
}

func readBrand(brand string) (ids.BrandID, error) {
	brandID, err := uuid.Parse(brand)
	if err != nil || brandID == uuid.Nil {
		return ids.BrandID{}, status.Error(codes.InvalidArgument, "brand_id: not a UUID")
	}
	return ids.BrandID{UUID: brandID}, nil
}
