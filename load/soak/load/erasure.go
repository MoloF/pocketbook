package load

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

const (
	// tombstoneWait is how long the projection of wallet-service may take
	// to hold the tombstone of an erased player.
	tombstoneWait = 30 * time.Second
	// eraserStake is the stake of the bets of the erasers.
	eraserStake = "5"
	// accountNotRemoved is the code of a 503 of DELETE /me after which the
	// player is erased and its login is still in the realm.
	accountNotRemoved = "ACCOUNT_NOT_REMOVED"
)

// eraseHalfway waits for half of the load and then erases the erasers, one
// after another. bets places their bets, pool reads the projection.
func (m *meRun) eraseHalfway(ctx, ticking context.Context, half time.Duration, bets *betLoad, pool *pgxpool.Pool) {
	timer := time.NewTimer(half)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ticking.Done():
		return
	}
	for _, s := range m.erasers {
		if ctx.Err() != nil {
			return
		}
		m.erase(ctx, s, bets, pool)
	}
}

// erase is one player erasing itself: a bet while it is a player, DELETE
// /me, its login gone from the realm, the tombstone in the projection of
// wallet-service, then a bet that is refused PLAYER_BLOCKED, a profile that
// is gone and a sign-in by its email that is refused. Keycloak has removed
// its user, so the realm forgets it.
func (m *meRun) erase(ctx context.Context, s *meState, bets *betLoad, pool *pgxpool.Pool) {
	fail := func(format string, args ...any) {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		m.failures = append(m.failures, fmt.Sprintf("the erasure of the player %s: ", s.id)+fmt.Sprintf(format, args...))
	}
	bets.place(ctx, m.eraserBet(bets, s), firstCall)

	// The token of the player leaves the renewals before DELETE /me is
	// sent, and a renewal of it in flight is waited for: BFF removes its
	// login from the realm, so a renewal beside the erasure would be
	// refused 401 (realm.beginErasure).
	m.realm.beginErasure(s.id.String())

	status, answer, err := m.sendRetried(ctx, http.MethodDelete, "/me", s.id, nil, nil)
	if m.noteErasure(s, status, answer); err != nil || status != http.StatusNoContent {
		fail("DELETE /me: status %d, %v; want 204", status, err)
		return
	}

	if err := m.realm.userGone(ctx, s.id.String()); err != nil {
		fail("after DELETE /me: %v", err)
	}
	if err := waitForTombstone(ctx, pool, s.id); err != nil {
		fail("%v", err)
		return
	}
	m.erasedPlayerIsGone(ctx, s, bets, fail)
	m.realm.forget(s.id.String())
}

// erasedPlayerIsGone checks what the service and BFF answer an erased
// player: its bet is refused PLAYER_BLOCKED, its profile is gone, and a
// sign-in by its email is refused as an email of nobody is, for the index of
// its email went with it.
func (m *meRun) erasedPlayerIsGone(ctx context.Context, s *meState, bets *betLoad, fail func(string, ...any)) {
	req := m.eraserBet(bets, s)
	bets.place(ctx, req, firstCall)
	if code := bets.Tally.codeOf(req); code != walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED.String() {
		fail("a bet after the erasure was answered %q, want PLAYER_BLOCKED", code)
	}
	if status, _, err := m.send(ctx, http.MethodGet, "/me", s.id, nil); err != nil || status != http.StatusNotFound {
		fail("GET /me after the erasure: status %d, %v; want 404", status, err)
	}
	status, _, err := m.sendRetried(ctx, http.MethodPost, signinRoute, uuid.Nil, map[string]string{
		"brand_id": m.brand.String(), "email": s.email, "password": "not-the-password",
	}, nil)
	if err != nil || status != http.StatusUnauthorized {
		fail("POST /signin by the email after the erasure: status %d, %v; want 401", status, err)
	}
}

// noteErasure notes what the last answer of DELETE /me says of the player:
// 204, erased, and one more eraser done; 503 ACCOUNT_NOT_REMOVED, erased by
// player-service with its login left in the realm, so that its tombstone is
// in player.events all the same and the projection must hold it; anything
// else, not erased.
func (m *meRun) noteErasure(s *meState, status int, answer []byte) {
	done := status == http.StatusNoContent
	if !done && (status != http.StatusServiceUnavailable || problemCode(answer) != accountNotRemoved) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s.erased = true
	s.version++
	if done {
		m.erased++
	}
}

// problemCode is the code of an error body of BFF, empty without one.
func problemCode(answer []byte) string {
	var problem struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(answer, &problem)
	return problem.Code
}

// eraserBet is a bet of an eraser on a selection of the line.
func (m *meRun) eraserBet(bets *betLoad, s *meState) *walletv1.PlaceBetRequest {
	selection, found := bets.line.Pick()
	if !found {
		selection = measure.LineState{Selection: uuid.Must(uuid.NewV7()).String(), Odds: oddsOfTheUnknown, Version: 1}
	}
	return &walletv1.PlaceBetRequest{
		BrandId:        m.brand.String(),
		PlayerId:       s.id.String(),
		IdempotencyKey: uuid.Must(uuid.NewV7()).String(),
		Selections:     []*betv1.BetSelection{{SelectionId: selection.Selection, Odds: selection.Odds, OddsVersion: selection.Version}},
		Stake:          eraserStake,
		Currency:       s.currency,
	}
}

// waitForTombstone waits until the projection of wallet-service holds the
// player as deleted.
func waitForTombstone(ctx context.Context, pool *pgxpool.Pool, player uuid.UUID) error {
	var deleted bool
	var readErr error
	return harness.Until(ctx, tombstoneWait, func() bool {
		readCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
		defer cancel()
		readErr = pool.QueryRow(readCtx, `SELECT deleted_at IS NOT NULL FROM bet.player_projection WHERE player_id = $1`, player).Scan(&deleted)
		return readErr == nil && deleted
	}, func() error {
		if readErr != nil {
			return fmt.Errorf("the projection of wallet-service could not be read %s after the erasure: %w", tombstoneWait, readErr)
		}
		return fmt.Errorf("the projection of wallet-service has no tombstone %s after the erasure", tombstoneWait)
	})
}
