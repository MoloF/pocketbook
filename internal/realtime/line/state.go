package line

import (
	"fmt"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/money"
)

// selectionState is a selection's last state.
type selectionState struct {
	event, market string
	odds          string
	status        linev1.MarketStatus
	version       int64
}

func (s selectionState) live() bool {
	return s.status == linev1.MarketStatus_MARKET_STATUS_OPEN || s.status == linev1.MarketStatus_MARKET_STATUS_SUSPENDED
}

// readState reads a selection's id and state out of its event; what the copy
// cannot keep is ErrInvalidState.
func readState(update *linev1.LineUpdated) (string, selectionState, error) {
	id := update.GetSelectionId()
	state := selectionState{
		event:   update.GetEventId(),
		market:  update.GetMarketId(),
		odds:    update.GetOdds(),
		status:  update.GetMarketStatus(),
		version: update.GetEnvelope().GetEntityVersion(),
	}
	switch {
	case !validID(id):
		return "", selectionState{}, fmt.Errorf("%w: selection_id %q", ErrInvalidState, id)
	case !validID(state.event) || !validID(state.market):
		return "", selectionState{}, fmt.Errorf("%w: the selection %s has the event %q and the market %q", ErrInvalidState, id, state.event, state.market)
	case state.version < 1:
		return "", selectionState{}, fmt.Errorf("%w: the selection %s has version %d, versions start at 1", ErrInvalidState, id, state.version)
	case statusName(state.status) == "":
		return "", selectionState{}, fmt.Errorf("%w: the selection %s has the status %s", ErrInvalidState, id, state.status)
	}
	if _, err := money.Parse(state.odds); err != nil {
		return "", selectionState{}, fmt.Errorf("%w: the odds of the selection %s: %w", ErrInvalidState, id, err)
	}
	return id, state, nil
}

// statusName is a market status as a client reads it; "" for one it never
// gets.
func statusName(status linev1.MarketStatus) string {
	switch status {
	case linev1.MarketStatus_MARKET_STATUS_OPEN:
		return "open"
	case linev1.MarketStatus_MARKET_STATUS_SUSPENDED:
		return "suspended"
	case linev1.MarketStatus_MARKET_STATUS_CLOSED:
		return "closed"
	default:
		return ""
	}
}
