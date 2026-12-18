package grpcapi

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/app"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// GetProfile reads a live player's profile, its journal row written in the
// same transaction (app.Players.GetProfile).
func (s *Server) GetProfile(ctx context.Context, req *playerv1.GetProfileRequest) (*playerv1.GetProfileResponse, error) {
	brandID, playerID, err := readIDs(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	player, err := s.players.GetProfile(ctx, brandID, playerID)
	if err != nil {
		return nil, failure(err)
	}
	answer, err := profileProto(player)
	if err != nil {
		return nil, err
	}
	return &playerv1.GetProfileResponse{Profile: answer}, nil
}

// SetLimits sets a live player's daily limit; an empty one is no limit
// (app.Players.SetLimits).
func (s *Server) SetLimits(ctx context.Context, req *playerv1.SetLimitsRequest) (*playerv1.SetLimitsResponse, error) {
	brandID, playerID, err := readIDs(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	limit := ""
	if text := req.GetLimits().GetDailyStake(); text != "" {
		amount, err := money.Parse(text)
		if err != nil || amount.Sign() < 0 {
			return nil, status.Error(codes.InvalidArgument, "limits.daily_stake: not an amount of zero or more")
		}
		limit = amount.String()
	}
	inForce, err := s.players.SetLimits(ctx, brandID, playerID, limit)
	if err != nil {
		return nil, failure(err)
	}
	dailyStake, err := profile.FormatLimit(inForce)
	if err != nil {
		return nil, internal(err)
	}
	return &playerv1.SetLimitsResponse{Limits: &playerv1.Limits{DailyStake: dailyStake}}, nil
}

// SubmitKyc keeps a live player's document, sealed (app.Players.SubmitKYC).
func (s *Server) SubmitKyc(ctx context.Context, req *playerv1.SubmitKycRequest) (*playerv1.SubmitKycResponse, error) {
	brandID, playerID, err := readIDs(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	document := pii.String(req.GetDocumentNumber())
	if !profile.ValidDocument(document) {
		return nil, status.Errorf(codes.InvalidArgument, "document_number: must be 1 to %d bytes of UTF-8", profile.MaxDocumentBytes)
	}
	if err := s.players.SubmitKYC(ctx, brandID, playerID, document); err != nil {
		return nil, failure(err)
	}
	return &playerv1.SubmitKycResponse{KycStatus: playerv1.KycStatus_KYC_STATUS_SUBMITTED}, nil
}

// Erase erases a player and answers its link to its user, nil when none was
// recorded (app.Players.Erase).
func (s *Server) Erase(ctx context.Context, req *playerv1.EraseRequest) (*playerv1.EraseResponse, error) {
	brandID, playerID, err := readIDs(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	login, err := s.players.Erase(ctx, brandID, playerID)
	if err != nil {
		return nil, failure(err)
	}
	return &playerv1.EraseResponse{Login: loginProto(login)}, nil
}

// profileProto is a player as its owner reads it, the fields revealed for
// the answer and nowhere else.
func profileProto(player profile.Player) (*playerv1.Profile, error) {
	dailyStake, err := profile.FormatLimit(player.DailyStake)
	if err != nil {
		return nil, internal(err)
	}
	return &playerv1.Profile{
		PlayerId:  player.ID.String(),
		FullName:  player.FullName.Reveal(),
		Email:     player.Email.Reveal(),
		Status:    app.StatusProto(player.Status),
		Currency:  player.Currency.String(),
		Limits:    &playerv1.Limits{DailyStake: dailyStake},
		KycStatus: kycProto(player.KYC),
	}, nil
}

func kycProto(kyc profile.KYC) playerv1.KycStatus {
	if kyc == profile.KYCSubmitted {
		return playerv1.KycStatus_KYC_STATUS_SUBMITTED
	}
	return playerv1.KycStatus_KYC_STATUS_NOT_SUBMITTED
}
