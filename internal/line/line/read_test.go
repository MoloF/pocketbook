package line

import (
	"testing"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// Every status has its value in the contract, read back as the same status;
// a contract value the line does not have reads as none.
func TestStatus_contract(t *testing.T) {
	statuses := map[Status]linev1.MarketStatus{
		Open:      linev1.MarketStatus_MARKET_STATUS_OPEN,
		Suspended: linev1.MarketStatus_MARKET_STATUS_SUSPENDED,
		Closed:    linev1.MarketStatus_MARKET_STATUS_CLOSED,
	}
	for status, want := range statuses {
		if got := status.MarketStatus(); got != want {
			t.Errorf("%s.MarketStatus() = %s, want %s", status, got, want)
		}
		if back, known := statusOf(want); !known || back != status {
			t.Errorf("statusOf(%s) = %s, %t; want %s", want, back, known, status)
		}
	}
	if s, known := statusOf(linev1.MarketStatus_MARKET_STATUS_UNSPECIFIED); known {
		t.Errorf("statusOf(UNSPECIFIED) = %s, want none", s)
	}
}

// Every match state has its value in the contract, read back as the same
// state; a match the feed has not described has the unspecified one, and
// the line reads that as none.
func TestMatchState_contract(t *testing.T) {
	states := map[MatchState]commonv1.EventState{
		Prematch: commonv1.EventState_EVENT_STATE_PREMATCH,
		Live:     commonv1.EventState_EVENT_STATE_LIVE,
		Finished: commonv1.EventState_EVENT_STATE_FINISHED,
	}
	for state, want := range states {
		if got := state.EventState(); got != want {
			t.Errorf("state %d: EventState() = %s, want %s", state, got, want)
		}
		if back, known := matchStateOf(want); !known || back != state {
			t.Errorf("matchStateOf(%s) = %d, %t; want %d", want, back, known, state)
		}
	}
	if got := MatchState(0).EventState(); got != commonv1.EventState_EVENT_STATE_UNSPECIFIED {
		t.Errorf("an undescribed match's EventState() = %s, want UNSPECIFIED", got)
	}
	if s, known := matchStateOf(commonv1.EventState_EVENT_STATE_UNSPECIFIED); known {
		t.Errorf("matchStateOf(UNSPECIFIED) = %d, want none", s)
	}
}
