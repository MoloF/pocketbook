package profile

import "errors"

// The operations' refusals. The transport turns each into its own answer;
// none of them leaves anything written.
var (
	// ErrNotFound means that the brand has no such live player, or the
	// email no finished registration. Every miss is the same, so the answer
	// tells nothing of which.
	ErrNotFound = errors.New("no such player")
	// ErrPlayerExists means that the player_id is registered.
	ErrPlayerExists = errors.New("the player is registered")
	// ErrPlayerErased means that the player_id was erased: its tombstone
	// refuses a registration for good.
	ErrPlayerErased = errors.New("the player was erased")
	// ErrEmailTaken means that another player of the brand holds the email.
	ErrEmailTaken = errors.New("another player of the brand has this email")
	// ErrLoginTaken means that the user is the login of another player.
	ErrLoginTaken = errors.New("the user is the login of another player")
	// ErrRegistering means that a registration of the player committed
	// while an erasure looked at it each time it tried.
	ErrRegistering = errors.New("the player is being registered")
)
