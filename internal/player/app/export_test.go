package app

import "context"

// SetOpen replaces how a sealed field is opened: a test wraps pii.Open to
// count the decryptions.
func (p *Players) SetOpen(open func(dataKey []byte, playerID, field string, sealed []byte) ([]byte, error)) {
	p.open = open
}

// SetBeforeAccess sets the hook run just before a player's journal row for
// reading its own profile is written, by GetProfile and by a repeated
// Register alike; nil takes it away.
func (p *Players) SetBeforeAccess(hook func(ctx context.Context) error) {
	p.beforeAccess = hook
}
