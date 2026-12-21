package main

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The lines the background of a failure scenario prints, one per logical
// bet, page and WebSocket event (bets.js).
const (
	betLinePrefix    = "KIND_LOAD_BET "
	pageLinePrefix   = "KIND_LOAD_PAGE "
	socketLinePrefix = "KIND_LOAD_WS "
)

// attempt is one request of a logical bet: its key, when it started, how
// long it took, and its answer — accepted, a refusal by its code, or the
// status it got. A bet that never reached its request, its player not
// signed in or the catalog unread, has the key "-".
type attempt struct {
	Key    string
	At     time.Time
	Took   time.Duration
	Answer string
}

// logicalBet is a bet of the client with every attempt it sent; its answer
// is that of its last attempt.
type logicalBet struct {
	Attempts []attempt
}

func (b logicalBet) start() time.Time { return b.Attempts[0].At }
func (b logicalBet) answer() string   { return b.Attempts[len(b.Attempts)-1].Answer }

// keys are the keys its attempts carried: one, unless the client repeated
// the bet under a new key.
func (b logicalBet) keys() []string {
	var keys []string
	for _, a := range b.Attempts {
		if a.Key != "-" && !slices.Contains(keys, a.Key) {
			keys = append(keys, a.Key)
		}
	}
	return keys
}

// answered tells whether the answer is the stand's word on the bet:
// accepted, or refused by a rule. No answer, a status the client repeats
// and IN_PROGRESS are not.
func answered(answer string) bool {
	return answer == "accepted" || (answer != "IN_PROGRESS" && answer != "no_answer" && !strings.HasPrefix(answer, "status_") &&
		!strings.HasPrefix(answer, "signin_") && !strings.HasPrefix(answer, "catalog_") && answer != "no_selection")
}

// answeredByRetry tells whether the bet got its answer only by a retry:
// its first attempt got none.
func (b logicalBet) answeredByRetry() bool {
	return len(b.Attempts) > 1 && answered(b.answer()) && !answered(b.Attempts[0].Answer)
}

// onlyRefusedFor tells whether every attempt of the bet got the status, so
// the stand never took it.
func (b logicalBet) onlyRefusedFor(status string) bool {
	for _, a := range b.Attempts {
		if a.Answer != status {
			return false
		}
	}
	return len(b.Attempts) > 0
}

// pageEvent is one page of the site: when it was asked for and its status.
type pageEvent struct {
	At     time.Time
	Status string
}

// socketEvent is one event of a WebSocket client: open, close with its code,
// or refused with what refused it.
type socketEvent struct {
	At   time.Time
	Kind string
	Code string
}

// clientLog is what the background of a scenario saw.
type clientLog struct {
	Bets    []logicalBet
	Pages   []pageEvent
	Sockets []socketEvent
}

// add reads a line of the log of k6, and tells whether it was one of the
// client's.
func (c *clientLog) add(line string) (bool, error) {
	switch {
	case strings.HasPrefix(line, betLinePrefix):
		bet, err := parseBetLine(strings.TrimPrefix(line, betLinePrefix))
		if err != nil {
			return true, err
		}
		c.Bets = append(c.Bets, bet)
	case strings.HasPrefix(line, pageLinePrefix):
		fields := strings.Fields(strings.TrimPrefix(line, pageLinePrefix))
		if len(fields) != 2 {
			return true, fmt.Errorf("a page reads %q, want its time and its status", line)
		}
		at, err := millis(fields[0])
		if err != nil {
			return true, err
		}
		c.Pages = append(c.Pages, pageEvent{At: at, Status: fields[1]})
	case strings.HasPrefix(line, socketLinePrefix):
		fields := strings.Fields(strings.TrimPrefix(line, socketLinePrefix))
		if len(fields) < 2 || len(fields) > 3 {
			return true, fmt.Errorf("an event of a WebSocket reads %q, want its time, its kind and its code", line)
		}
		at, err := millis(fields[0])
		if err != nil {
			return true, err
		}
		event := socketEvent{At: at, Kind: fields[1]}
		if len(fields) == 3 {
			event.Code = fields[2]
		}
		c.Sockets = append(c.Sockets, event)
	default:
		return false, nil
	}
	return true, nil
}

// parseBetLine reads the attempts of a logical bet, key:start:took:answer
// each, separated by commas.
func parseBetLine(text string) (logicalBet, error) {
	var bet logicalBet
	for _, part := range strings.Split(strings.TrimSpace(text), ",") {
		fields := strings.SplitN(part, ":", 4)
		if len(fields) != 4 {
			return logicalBet{}, fmt.Errorf("an attempt of a bet reads %q, want key:start:took:answer", part)
		}
		at, err := millis(fields[1])
		if err != nil {
			return logicalBet{}, err
		}
		took, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil {
			return logicalBet{}, fmt.Errorf("an attempt of a bet reads %q: %w", part, err)
		}
		bet.Attempts = append(bet.Attempts, attempt{Key: fields[0], At: at, Took: time.Duration(took) * time.Millisecond, Answer: fields[3]})
	}
	return bet, nil
}

func millis(text string) (time.Time, error) {
	ms, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("a time of the client reads %q: %w", text, err)
	}
	return time.UnixMilli(ms).UTC(), nil
}

// The phases of a scenario's load: before the fault, while it holds, and
// after the return.
const (
	phaseBefore = "before"
	phaseDuring = "during"
	phaseAfter  = "after"
)

var phaseOrder = []string{phaseBefore, phaseDuring, phaseAfter}

// timeline is when the fault began, when the program undid it, and when
// the pods were ready again.
type timeline struct {
	FaultStart time.Time `json:"fault_start,omitzero"`
	Returned   time.Time `json:"returned,omitzero"`
	Ready      time.Time `json:"ready,omitzero"`
}

// phaseOf is the phase of a moment: with no fault made all is before it,
// and with the stand never returned all from the fault on is during it.
func (t timeline) phaseOf(at time.Time) string {
	switch {
	case t.FaultStart.IsZero() || at.Before(t.FaultStart):
		return phaseBefore
	case t.Returned.IsZero() || at.Before(t.Returned):
		return phaseDuring
	}
	return phaseAfter
}

// clientView is what the client saw, phase by phase: the answers of its
// logical bets and of their attempts, the status of the pages, and the
// events of the WebSocket clients.
type clientView struct {
	Bets     map[string]map[string]int `json:"bets"`
	Attempts map[string]map[string]int `json:"attempts"`
	Pages    map[string]map[string]int `json:"pages"`
	Sockets  map[string]map[string]int `json:"sockets"`
	// AnsweredByRetry are the logical bets begun once the fault began that
	// got their answer only by a retry.
	AnsweredByRetry int `json:"answered_by_retry"`
	// Tail503S is how long after the pods were ready again the client still
	// got 503, the tail while BFF finds a pod that came back; 0 without one.
	// With no ready pods seen it counts from the return, and Tail503FromReturn
	// says so; a stand never returned has no tail.
	Tail503S          float64 `json:"tail_503_s"`
	Tail503FromReturn bool    `json:"tail_503_from_return,omitempty"`
}

func count(by map[string]map[string]int, phase, what string) {
	if by[phase] == nil {
		by[phase] = map[string]int{}
	}
	by[phase][what]++
}

// viewOf splits what the client saw by the phases of the timeline.
func viewOf(c clientLog, t timeline) clientView {
	v := clientView{
		Bets: map[string]map[string]int{}, Attempts: map[string]map[string]int{},
		Pages: map[string]map[string]int{}, Sockets: map[string]map[string]int{},
	}
	ready := t.Ready
	if ready.IsZero() {
		ready, v.Tail503FromReturn = t.Returned, !t.Returned.IsZero()
	}
	for _, bet := range c.Bets {
		count(v.Bets, t.phaseOf(bet.start()), bet.answer())
		for _, a := range bet.Attempts {
			count(v.Attempts, t.phaseOf(a.At), a.Answer)
			if a.Answer == "status_503" && !ready.IsZero() && !a.At.Before(ready) {
				v.Tail503S = max(v.Tail503S, a.At.Sub(ready).Seconds())
			}
		}
		if bet.answeredByRetry() && !bet.start().Before(t.FaultStart) {
			v.AnsweredByRetry++
		}
	}
	for _, p := range c.Pages {
		count(v.Pages, t.phaseOf(p.At), p.Status)
	}
	for _, s := range c.Sockets {
		count(v.Sockets, t.phaseOf(s.At), strings.TrimSpace(s.Kind+" "+s.Code))
	}
	return v
}
