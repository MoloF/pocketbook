package grpcapi

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/app"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/pagetoken"
)

// FindPlayer finds the live player of an email in the brand, its
// registration finished, by the blind index alone. A brand that is no UUID,
// an email that is no address and an email of nobody are all the same
// NOT_FOUND, so that the answer tells nothing of which.
//
// Without an actor it is BFF's sign-in, answered with the player_id alone.
// With one it is a staff member's search, written to the journal and
// answered with the player's summary.
func (s *Server) FindPlayer(ctx context.Context, req *playerv1.FindPlayerRequest) (*playerv1.FindPlayerResponse, error) {
	brand, err := uuid.Parse(req.GetBrandId())
	email := readEmail(req.GetEmail())
	if err != nil || brand == uuid.Nil || !profile.ValidEmail(email) {
		return nil, notFound()
	}
	brandID := ids.BrandID{UUID: brand}
	if req.GetActorId() == "" && req.GetActorRole() == "" {
		playerID, err := s.players.FindByEmail(ctx, brandID, email)
		if err != nil {
			return nil, failure(err)
		}
		return &playerv1.FindPlayerResponse{PlayerId: playerID.String()}, nil
	}
	staff := profile.Staff{ID: req.GetActorId(), Role: req.GetActorRole()}
	if !staff.ValidID() {
		return nil, status.Errorf(codes.InvalidArgument, "actor_id: must be 1 to %d bytes of text", profile.MaxActorBytes)
	}
	if !staff.ValidRole() {
		return nil, status.Errorf(codes.InvalidArgument, "actor_role: must be one of %s", strings.Join(profile.StaffRoles, ", "))
	}
	summary, err := s.players.Search(ctx, brandID, email, staff)
	if err != nil {
		return nil, failure(err)
	}
	answer, err := summaryProto(summary)
	if err != nil {
		return nil, err
	}
	return &playerv1.FindPlayerResponse{PlayerId: summary.ID.String(), Player: answer}, nil
}

// ListPlayers' page size: what a request that names none gets, and the
// most any request gets.
const (
	defaultPageSize = 20
	maxPageSize     = 100
)

// firstPageAt starts the first page after every player.
var firstPageAt = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)

// ListPlayers lists the brand's live players whose registration is finished,
// the newest first, a page at a time, without personal data
// (app.Players.ListPlayers).
func (s *Server) ListPlayers(ctx context.Context, req *playerv1.ListPlayersRequest) (*playerv1.ListPlayersResponse, error) {
	page, size, err := readPage(req)
	if err != nil {
		return nil, err
	}
	summaries, err := s.players.ListPlayers(ctx, page)
	if err != nil {
		return nil, failure(err)
	}
	response := &playerv1.ListPlayersResponse{}
	if len(summaries) > int(size) {
		summaries = summaries[:size]
		last := summaries[len(summaries)-1]
		response.NextPageToken = pagetoken.Encode(last.CreatedAt, last.ID.UUID)
	}
	for _, summary := range summaries {
		answer, err := summaryProto(summary)
		if err != nil {
			return nil, err
		}
		response.Players = append(response.Players, answer)
	}
	return response, nil
}

// readPage reads which page a ListPlayers asks for and its size. The page
// reads one player more than its size, to tell whether another follows.
func readPage(req *playerv1.ListPlayersRequest) (app.PlayerPage, int32, error) {
	brandID, err := readBrand(req.GetBrandId())
	if err != nil {
		return app.PlayerPage{}, 0, err
	}
	size := req.GetPageSize()
	switch {
	case size < 0:
		return app.PlayerPage{}, 0, status.Error(codes.InvalidArgument, "page_size: negative")
	case size == 0:
		size = defaultPageSize
	case size > maxPageSize:
		size = maxPageSize
	}
	page := app.PlayerPage{BrandID: brandID, AfterAt: firstPageAt, Limit: size + 1}
	if token := req.GetPageToken(); token != "" {
		at, id, err := pagetoken.Decode(token)
		if err != nil {
			return app.PlayerPage{}, 0, status.Error(codes.InvalidArgument, "page_token: not one ListPlayers gave")
		}
		page.AfterAt, page.AfterID = at, ids.PlayerID{UUID: id}
	}
	return page, size, nil
}

// summaryProto is a player as the back-office lists it: no personal data.
func summaryProto(summary profile.Summary) (*playerv1.PlayerSummary, error) {
	dailyStake, err := profile.FormatLimit(summary.DailyStake)
	if err != nil {
		return nil, internal(err)
	}
	id := summary.ID.String()
	return &playerv1.PlayerSummary{
		PlayerId:  id,
		MaskedId:  maskedID(id),
		Status:    app.StatusProto(summary.Status),
		Currency:  summary.Currency.String(),
		KycStatus: kycProto(summary.KYC),
		Limits:    &playerv1.Limits{DailyStake: dailyStake},
		CreatedAt: timestamppb.New(summary.CreatedAt),
	}, nil
}

// maskedID is what a back-office screen shows of a player: "pl_" and the
// last six characters of its id.
func maskedID(playerID string) string {
	return "pl_" + playerID[len(playerID)-6:]
}
