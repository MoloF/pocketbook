package grpcapi

import (
	"context"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/app"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// Register registers a player of the brand, or answers the unfinished
// registration a repeat of its sign-up started (app.Players.Register).
func (s *Server) Register(ctx context.Context, req *playerv1.RegisterRequest) (*playerv1.RegisterResponse, error) {
	registration, err := s.readRegistration(req)
	if err != nil {
		return nil, err
	}
	registered, err := s.players.Register(ctx, registration)
	if err != nil {
		return nil, failure(err)
	}
	answer, err := profileProto(registered.Player)
	if err != nil {
		return nil, err
	}
	return &playerv1.RegisterResponse{Profile: answer, Login: loginProto(registered.Login)}, nil
}

// readRegistration reads a sign-up, the fields in the order they are
// checked. A refusal names the field, never its value.
func (s *Server) readRegistration(req *playerv1.RegisterRequest) (app.Registration, error) {
	brandID, playerID, err := readIDs(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return app.Registration{}, err
	}
	currency, currencyErr := money.ParseCurrency(req.GetCurrency())
	r := app.Registration{
		BrandID:  brandID,
		PlayerID: playerID,
		FullName: pii.String(req.GetFullName()),
		Email:    readEmail(req.GetEmail()),
		Currency: currency,
		Key:      req.GetIdempotencyKey(),
	}
	switch {
	case !profile.ValidName(r.FullName):
		return app.Registration{}, status.Errorf(codes.InvalidArgument, "full_name: must be 1 to %d bytes of UTF-8", profile.MaxNameBytes)
	case !profile.ValidEmail(r.Email):
		return app.Registration{}, status.Errorf(codes.InvalidArgument, "email: must be an address of at most %d bytes", profile.MaxEmailBytes)
	case currencyErr != nil || !slices.Contains(s.currencies, currency):
		return app.Registration{}, status.Error(codes.InvalidArgument, "currency: not a currency the service takes")
	case !profile.ValidKey(r.Key):
		return app.Registration{}, status.Errorf(codes.InvalidArgument, "idempotency_key: must be 1 to %d bytes", profile.MaxKeyBytes)
	}
	return r, nil
}

// readEmail reads an email as the service keeps it: trimmed of the spaces
// around it, its case kept.
func readEmail(email string) pii.String {
	return pii.String(strings.TrimSpace(email))
}

// RecordLogin links a live player of the brand to its user at the identity
// provider (app.Players.RecordLogin).
func (s *Server) RecordLogin(ctx context.Context, req *playerv1.RecordLoginRequest) (*playerv1.RecordLoginResponse, error) {
	brandID, playerID, err := readIDs(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	login := profile.Login{Issuer: req.GetLogin().GetIssuer(), UserID: req.GetLogin().GetUserId()}
	if !profile.ValidIssuer(login.Issuer) {
		return nil, status.Error(codes.InvalidArgument, "login.issuer: not the URL of a realm")
	}
	if !profile.ValidUserID(login.UserID) {
		return nil, status.Error(codes.InvalidArgument, "login.user_id: empty or too long")
	}
	if err := s.players.RecordLogin(ctx, brandID, playerID, login); err != nil {
		return nil, failure(err)
	}
	return &playerv1.RecordLoginResponse{}, nil
}

// FinishRegistration finishes a live player's registration once BFF has made
// its login (app.Players.FinishRegistration).
func (s *Server) FinishRegistration(ctx context.Context, req *playerv1.FinishRegistrationRequest) (*playerv1.FinishRegistrationResponse, error) {
	brandID, playerID, err := readIDs(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	if err := s.players.FinishRegistration(ctx, brandID, playerID); err != nil {
		return nil, failure(err)
	}
	return &playerv1.FinishRegistrationResponse{}, nil
}

// loginProto is a link as the contract writes it; nil for none.
func loginProto(login *profile.Login) *playerv1.Login {
	if login == nil {
		return nil
	}
	return &playerv1.Login{Issuer: login.Issuer, UserId: login.UserID}
}
