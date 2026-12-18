package profile

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/pkg/ids"
)

// Access is a row of the journal: whose personal data was read, by whom,
// with which role, why, and in which trace. A read whose row is not written
// gets no answer.
type Access struct {
	PlayerID ids.PlayerID
	ActorID  string
	Role     string
	Purpose  string
	// TraceID is the call's trace, empty without one.
	TraceID string
}

// The two reads the journal knows, and the purpose the table ties to each
// role: a player reads its own profile, the staff searches by email.
const (
	rolePlayer         = "player"
	purposeSelfView    = "self_view"
	purposeStaffSearch = "staff_search"
)

// StaffRoles are the roles a staff search may name; root is the staff of
// every brand.
var StaffRoles = []string{"support", "finance", "admin", "root"}

// Staff is a member of staff who searches players: its token's subject,
// a login in the realm rather than a UUID, and its role.
type Staff struct {
	ID   string
	Role string
}

// SelfView is the journal row of a player reading its own profile.
func SelfView(playerID ids.PlayerID, traceID string) Access {
	return Access{PlayerID: playerID, ActorID: playerID.String(), Role: rolePlayer, Purpose: purposeSelfView, TraceID: traceID}
}

// Searched is the journal row of a staff search that found the player.
func (s Staff) Searched(playerID ids.PlayerID, traceID string) Access {
	return Access{PlayerID: playerID, ActorID: s.ID, Role: s.Role, Purpose: purposeStaffSearch, TraceID: traceID}
}

// ValidID reports whether the subject is text the journal takes: 1 to
// MaxActorBytes bytes of UTF-8 without a zero byte, and not the zero UUID.
func (s Staff) ValidID() bool {
	return s.ID != "" && len(s.ID) <= MaxActorBytes && utf8.ValidString(s.ID) && !strings.ContainsRune(s.ID, 0) && s.ID != uuid.Nil.String()
}

// ValidRole reports whether the role is one of StaffRoles.
func (s Staff) ValidRole() bool {
	return slices.Contains(StaffRoles, s.Role)
}
