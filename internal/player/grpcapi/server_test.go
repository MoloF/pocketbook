package grpcapi

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/MoloF/pocketbook/internal/player/profile"
)

// Every error a scenario returns becomes its one status here: the code,
// the text the caller reads and, for a refusal BFF tells apart, the reason.
// The service's own failures, INTERNAL, are met in app's tests, where a key
// that does not open makes one.
func TestFailure(t *testing.T) {
	database := errors.New(`ERROR: relation "player.players" does not exist (SQLSTATE 42P01)`)
	tests := []struct {
		name    string
		err     error
		code    codes.Code
		message string
		reason  string
	}{
		{"no such player", profile.ErrNotFound, codes.NotFound, "no such player", ""},
		{"an email taken", profile.ErrEmailTaken, codes.AlreadyExists, "another player of the brand has this email", ReasonEmailTaken},
		{"a player registered", profile.ErrPlayerExists, codes.AlreadyExists, "the player is registered", ReasonPlayerExists},
		{"a player erased", profile.ErrPlayerErased, codes.FailedPrecondition, "the player was erased", ReasonPlayerErased},
		{"a user taken", profile.ErrLoginTaken, codes.AlreadyExists, "the user is the login of another player", ""},
		{"a registration under the erasure", profile.ErrRegistering, codes.Unavailable, "the player is being registered, try again", ""},
		{"a deadline", context.DeadlineExceeded, codes.DeadlineExceeded, "context deadline exceeded", ""},
		{"a wrapped cancel", fmt.Errorf("query: %w", context.Canceled), codes.Canceled, "query: context canceled", ""},
		{"the database", database, codes.Unavailable, "player-service: the database: " + database.Error(), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := status.Convert(failure(tt.err))
			if got.Code() != tt.code || got.Message() != tt.message || reasonOf(got) != tt.reason {
				t.Errorf("failure = %s %q %q, want %s %q %q", got.Code(), got.Message(), reasonOf(got), tt.code, tt.message, tt.reason)
			}
		})
	}
}

func reasonOf(s *status.Status) string {
	for _, detail := range s.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}
