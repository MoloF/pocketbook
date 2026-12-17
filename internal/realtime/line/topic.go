package line

import "strings"

// The topics a client subscribes to: event:<id> carries every market of an
// event, market:<id> one market, live the events with a market open or
// suspended.
const (
	topicLive    = "live"
	eventPrefix  = "event:"
	marketPrefix = "market:"
	// maxIDLength bounds an id in a topic; the line's ids are UUIDs.
	maxIDLength = 64
)

// ValidTopic tells whether a client may name the topic.
func ValidTopic(topic string) bool {
	if topic == topicLive {
		return true
	}
	for _, prefix := range []string{eventPrefix, marketPrefix} {
		if id, found := strings.CutPrefix(topic, prefix); found {
			return validID(id)
		}
	}
	return false
}

// validID accepts what an id of the line is: a UUID in the stand, and in any
// case letters, digits, '-' and '_', maxIDLength at most.
func validID(id string) bool {
	if id == "" || len(id) > maxIDLength {
		return false
	}
	for _, r := range id {
		if !isIDRune(r) {
			return false
		}
	}
	return true
}

func isIDRune(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_'
}

// Snapshot is a valid topic's whole state now. A topic the copy does not
// know gets an empty one.
func (l *Line) Snapshot(topic string) any {
	if topic == topicLive {
		return l.liveView()
	}
	if id, found := strings.CutPrefix(topic, eventPrefix); found {
		return l.eventView(id)
	}
	id, _ := strings.CutPrefix(topic, marketPrefix)
	return l.marketView(id)
}

// Delta is a change's delta of one topic. Item is what it is about, the
// selection or, in live, the event: a later delta of the same item replaces
// it in a client's queue.
type Delta struct {
	Topic, Item string
	Data        any
}

// Deltas are the change's deltas: one of the selection's event, one of its
// market, and one of live when the event came into it or left it. Each
// carries the selection's whole state with its version, so a delta that
// replaces an older one loses nothing.
func (c Change) Deltas() []Delta {
	view := SelectionView{SelectionID: c.selection, MarketID: c.state.market}
	if c.removed {
		view.Removed = true
	} else {
		view.Odds, view.Status, view.Version = c.state.odds, statusName(c.state.status), c.state.version
	}
	// One boxed value serves both topics; each encodes it on its own.
	var selections any = SelectionsDelta{Selections: []SelectionView{view}}
	deltas := make([]Delta, 0, 3)
	deltas = append(deltas,
		Delta{Topic: eventPrefix + c.state.event, Item: c.selection, Data: selections},
		Delta{Topic: marketPrefix + c.state.market, Item: c.selection, Data: selections},
	)
	if !c.liveChanged {
		return deltas
	}
	live := LiveDelta{Removed: []string{c.state.event}}
	if c.live {
		live = LiveDelta{Added: []string{c.state.event}}
	}
	return append(deltas, Delta{Topic: topicLive, Item: c.state.event, Data: live})
}
