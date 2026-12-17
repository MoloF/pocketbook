package wsapi

import "time"

// commandLimit is a connection's token bucket of commands: perSecond tokens a
// second, burst at most.
type commandLimit struct {
	perSecond, burst float64
	tokens           float64
	last             time.Time
}

func newCommandLimit(perSecond, burst int) *commandLimit {
	return &commandLimit{perSecond: float64(perSecond), burst: float64(burst), tokens: float64(burst)}
}

// allow takes a token for a command at now, or reports that there is none.
func (l *commandLimit) allow(now time.Time) bool {
	if !l.last.IsZero() && now.After(l.last) {
		l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.perSecond)
	}
	l.last = now
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}
