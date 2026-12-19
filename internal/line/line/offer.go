package line

import "github.com/MoloF/pocketbook/pkg/ids"

// Offer is what the line offers on a match: the markets with selections in
// the line, in ID order, and the feed's last description of the match.
type Offer struct {
	Match   Match
	Markets []MarketOffer
}

// MarketOffer is an offered market with its selections in ID order. Its
// status is its selections': Closed once it has its result; otherwise Open
// while one of them is open, Suspended when none is. Kind is zero until the
// feed describes the market.
type MarketOffer struct {
	ID         ids.MarketID
	Status     Status
	Kind       Kind
	Selections []SelectionOffer
}

// SelectionOffer is an offered selection. A selection the feed describes in
// another market than the line has it in gets no kind.
type SelectionOffer struct {
	ID   ids.SelectionID
	Kind Kind
}

// SelectionName names a selection for the bet history, which outlives the
// line: its match and the kinds of its market and of itself.
type SelectionName struct {
	Event     ids.MatchID
	Market    Kind
	Selection Kind
}

// Changes are what the line hands to the catalog in one take.
type Changes struct {
	// Offers holds every match whose offer has changed since the last
	// take; nil when the line offers nothing on it any more.
	Offers map[ids.MatchID]*Offer
	// Offered lists the matches the line offers something on, in ID order.
	Offered []ids.MatchID
	// MatchNames and SelectionNames are the names not handed out yet: the
	// match is described, and so is the selection, in the market the line
	// has it in. Each is handed out once, and again with a whole take.
	MatchNames     map[ids.MatchID]Match
	SelectionNames map[ids.SelectionID]SelectionName
}

// TakeChanges returns the offers changed since the last take, with the
// names not handed out yet, and counts them as taken. With all, every match
// and every name counts as changed.
func (l *Line) TakeChanges(all bool) Changes {
	l.mu.Lock()
	defer l.mu.Unlock()
	if all {
		for id := range l.events {
			l.changed[id] = true
		}
	}
	c := Changes{
		Offers:         make(map[ids.MatchID]*Offer, len(l.changed)),
		MatchNames:     map[ids.MatchID]Match{},
		SelectionNames: map[ids.SelectionID]SelectionName{},
	}
	for id := range l.changed {
		c.Offers[id] = l.offerOf(id)
		l.name(id, all, &c)
	}
	clear(l.changed)
	for _, id := range sortedIDs(l.events) {
		if l.offers(id) {
			c.Offered = append(c.Offered, id)
		}
	}
	return c
}

// PutBack returns changes nobody could keep: their matches count as changed
// again, and their names as not handed out.
func (l *Line) PutBack(c Changes) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for id := range c.Offers {
		l.changed[id] = true
	}
	for id := range c.MatchNames {
		if ev := l.events[id]; ev != nil {
			ev.named = false
		}
	}
	for id := range c.SelectionNames {
		if current := l.selections[id]; current != nil {
			current.named = false
		}
	}
}

// offers tells whether the line offers something on the match: a market
// it knows only from its result, kept to keep late odds out, has nothing to
// offer, and neither has a match whose selections have all left the line.
// The caller holds mu.
func (l *Line) offers(id ids.MatchID) bool {
	ev := l.events[id]
	if ev == nil {
		return false
	}
	for _, m := range ev.markets {
		if len(m.selections) > 0 {
			return true
		}
	}
	return false
}

// offerOf returns the line's offer on the match, nil when it offers
// nothing. The caller holds mu.
func (l *Line) offerOf(id ids.MatchID) *Offer {
	if !l.offers(id) {
		return nil
	}
	ev, d := l.events[id], l.descriptions[id]
	offer := &Offer{}
	if d != nil {
		offer.Match = d.match
	}
	for _, marketID := range sortedIDs(ev.markets) {
		if m := ev.markets[marketID]; len(m.selections) > 0 {
			offer.Markets = append(offer.Markets, l.marketOffer(marketID, m, d))
		}
	}
	return offer
}

// marketOffer returns the offer of a market with selections. The caller
// holds mu.
func (l *Line) marketOffer(id ids.MarketID, m *market, d *description) MarketOffer {
	offer := MarketOffer{ID: id, Status: Suspended}
	if !m.closedAt.IsZero() {
		offer.Status = Closed
	}
	if d != nil {
		offer.Kind = d.markets[id]
	}
	for _, selectionID := range sortedIDs(m.selections) {
		if offer.Status != Closed && l.selections[selectionID].state.Status == Open {
			offer.Status = Open
		}
		kind, _ := d.selectionIn(selectionID, id)
		offer.Selections = append(offer.Selections, SelectionOffer{ID: selectionID, Kind: kind})
	}
	return offer
}

// name adds to c the match's name and its selections' names not handed out
// yet, every one with again, and counts them handed out. A match the line
// offers nothing on, one it knows only from its results among them, has no
// selection a bet could take, and its name would outlive it in Redis for
// nothing. The caller holds mu.
func (l *Line) name(id ids.MatchID, again bool, c *Changes) {
	ev, d := l.events[id], l.descriptions[id]
	if ev == nil || d == nil || !l.offers(id) {
		return
	}
	if again || !ev.named {
		c.MatchNames[id] = d.match
		ev.named = true
	}
	for marketID, m := range ev.markets {
		for selectionID := range m.selections {
			current := l.selections[selectionID]
			kind, described := d.selectionIn(selectionID, marketID)
			if !described || (current.named && !again) {
				continue
			}
			c.SelectionNames[selectionID] = SelectionName{Event: id, Market: d.markets[marketID], Selection: kind}
			current.named = true
		}
	}
}
