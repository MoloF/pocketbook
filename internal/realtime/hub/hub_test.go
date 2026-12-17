package hub

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
)

// message is a queued message, decoded.
type message struct {
	ID    *int64          `json:"id"`
	Type  string          `json:"type"`
	Code  string          `json:"code"`
	Topic string          `json:"topic"`
	Seq   int64           `json:"seq"`
	Data  json.RawMessage `json:"data"`
}

// drain returns the messages waiting for the client, decoded, and leaves the
// queue empty.
func drain(t *testing.T, c *Client) []message {
	t.Helper()
	var messages []message
	for {
		frame, end := c.Next()
		if end != nil || frame == nil {
			return messages
		}
		var m message
		if err := json.Unmarshal(frame, &m); err != nil {
			t.Fatalf("a message that is no JSON: %s", frame)
		}
		messages = append(messages, m)
	}
}

func testHub(t *testing.T, maxTopics int) *Hub {
	t.Helper()
	l := line.New(time.Now)
	l.StartFrom(map[int32]int64{})
	return New(l, Limits{Connections: 100, Guests: 50, Topics: maxTopics})
}

func newPlayer() personal.Player {
	return personal.Player{ID: uuid.Must(uuid.NewV7()).String(), Brand: uuid.Must(uuid.NewV7()).String()}
}

func connected(h *Hub, p personal.Player, limit int) *Client {
	c := NewClient(p, limit, time.Now().Add(time.Hour), nil)
	h.Register(c)
	return c
}

// openState is an open selection's state at the version.
func openState(selection, event, market, odds string, version int64) *linev1.LineUpdated {
	return &linev1.LineUpdated{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version},
		EventId:  event, MarketId: market, SelectionId: selection, Odds: odds,
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
	}
}

func position(offset int64) line.Position {
	return line.Position{Offset: offset, Written: time.Now(), End: offset + 1}
}

// lineUpdate is a state of a selection of the market m1 of the event e1.
type lineUpdate struct {
	selection, odds string
	version         int64
}

func update(selection, odds string, version int64) lineUpdate {
	return lineUpdate{selection: selection, odds: odds, version: version}
}

func applyAll(t *testing.T, h *Hub, updates ...lineUpdate) {
	t.Helper()
	for i, u := range updates {
		if err := h.ApplyState(openState(u.selection, "e1", "m1", u.odds, u.version), position(int64(i))); err != nil {
			t.Fatal(err)
		}
	}
}

// The subscription gets ack, then the topic's snapshot with its seq, then the
// deltas with a larger one.
func TestSubscribe(t *testing.T) {
	h := testHub(t, 200)
	applyAll(t, h, update("s1", "1.85", 1))
	c := connected(h, newPlayer(), 256)
	h.Subscribe(c, 7, []string{"event:e1"})
	applyAll(t, h, update("s1", "1.90", 2))

	got := drain(t, c)
	if len(got) != 3 || got[0].Type != "ack" || *got[0].ID != 7 || got[1].Type != "snapshot" || got[2].Type != "delta" {
		t.Fatalf("the messages = %+v, want ack 7, snapshot, delta", got)
	}
	if got[1].Topic != "event:e1" || got[2].Topic != "event:e1" || got[2].Seq <= got[1].Seq {
		t.Errorf("snapshot %s seq %d, delta %s seq %d: want the delta of the topic after the snapshot", got[1].Topic, got[1].Seq, got[2].Topic, got[2].Seq)
	}
	var snapshot line.EventSnapshot
	if err := json.Unmarshal(got[1].Data, &snapshot); err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Markets) != 1 || snapshot.Markets[0].Selections[0].Odds != "1.85" {
		t.Errorf("the snapshot = %+v, want s1 at 1.85", snapshot)
	}
	var delta line.SelectionsDelta
	if err := json.Unmarshal(got[2].Data, &delta); err != nil {
		t.Fatal(err)
	}
	if want := []line.SelectionView{{SelectionID: "s1", MarketID: "m1", Odds: "1.90", Status: "open", Version: 2}}; !reflect.DeepEqual(delta.Selections, want) {
		t.Errorf("the delta = %+v, want %+v", delta.Selections, want)
	}
}

// While the client is busy, a new delta of a selection replaces the one still
// waiting in its queue; it goes to the end, and the topic's seq keeps growing
// in the order the client reads.
func TestApplyState_replacesWaiting(t *testing.T) {
	h := testHub(t, 200)
	applyAll(t, h, update("s1", "1.85", 1), update("s2", "2.10", 1))
	c := connected(h, newPlayer(), 256)
	h.Subscribe(c, 1, []string{"market:m1"})
	drain(t, c)

	applyAll(t, h, update("s1", "1.86", 2), update("s2", "2.20", 2), update("s1", "1.87", 3))
	got := drain(t, c)
	if len(got) != 2 {
		t.Fatalf("%d messages wait, want 2: the second delta of s1 replaced the first", len(got))
	}
	var seqs []int64
	var odds []string
	for _, m := range got {
		var delta line.SelectionsDelta
		if err := json.Unmarshal(m.Data, &delta); err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, m.Seq)
		odds = append(odds, delta.Selections[0].SelectionID+" "+delta.Selections[0].Odds)
	}
	if !reflect.DeepEqual(odds, []string{"s2 2.20", "s1 1.87"}) || seqs[0] >= seqs[1] {
		t.Errorf("the queue holds %v with seq %v, want s2 2.20 then s1 1.87 with a growing seq", odds, seqs)
	}
}

// A delta is encoded once, and every subscriber gets the same bytes.
func TestApplyState_encodedOnce(t *testing.T) {
	h := testHub(t, 200)
	applyAll(t, h, update("s1", "1.85", 1))
	a, b := connected(h, newPlayer(), 256), connected(h, newPlayer(), 256)
	for _, c := range []*Client{a, b} {
		h.Subscribe(c, 1, []string{"market:m1"})
		drain(t, c)
	}
	applyAll(t, h, update("s1", "1.90", 2))
	fa, _ := a.Next()
	fb, _ := b.Next()
	if fa == nil || fb == nil || &fa[0] != &fb[0] {
		t.Errorf("the two subscribers got different bytes of one delta: %s and %s", fa, fb)
	}
}

// The queue of a client that does not read fills, and the client is told to
// close with 1013; the client next to it gets every delta, and the hub never
// waited for either.
func TestApplyState_fullQueue(t *testing.T) {
	h := testHub(t, 200)
	slow, fast := connected(h, newPlayer(), 4), connected(h, newPlayer(), 256)
	for _, c := range []*Client{slow, fast} {
		h.Subscribe(c, 1, []string{"market:m1"})
	}
	drain(t, fast)
	var updates []lineUpdate
	for i := range 20 {
		updates = append(updates, update(fmt.Sprintf("s%d", i), "1.85", 1))
	}
	applyAll(t, h, updates...)

	if end := slow.Ended(); end == nil || end.Code != websocket.StatusTryAgainLater {
		t.Fatalf("the slow client ends with %+v, want 1013", end)
	}
	if slow.pending() != 0 {
		t.Errorf("%d messages are kept for a client that is closing", slow.pending())
	}
	if got := drain(t, fast); len(got) != 20 {
		t.Errorf("the fast client got %d deltas, want 20", len(got))
	}
}

// A personal event reaches the connections whose ticket has its player and
// its brand, and no other: not those of the player under another brand, not
// those of another player of the brand.
func TestDeliver(t *testing.T) {
	h := testHub(t, 200)
	owner := newPlayer()
	sameIDOtherBrand := personal.Player{ID: owner.ID, Brand: newPlayer().Brand}
	sameBrandOtherPlayer := personal.Player{ID: newPlayer().ID, Brand: owner.Brand}
	first, second := connected(h, owner, 256), connected(h, owner, 256)
	strangers := []*Client{connected(h, sameIDOtherBrand, 256), connected(h, sameBrandOtherPlayer, 256)}

	h.Deliver(owner, personal.Bet{Kind: "bet", BetID: "b1", Status: "accepted"})
	for _, c := range []*Client{first, second} {
		if got := drain(t, c); len(got) != 1 || got[0].Type != "event" {
			t.Errorf("a connection of the player got %+v, want the event", got)
		}
	}
	for _, c := range strangers {
		if got := drain(t, c); len(got) != 0 {
			t.Errorf("a connection of %+v got %+v, want nothing", c.player, got)
		}
	}
}

// A subscription that would go beyond the limit of topics is refused whole
// with TOO_MANY_TOPICS and changes nothing; a topic named twice, or one the
// connection has, counts once.
func TestSubscribe_tooManyTopics(t *testing.T) {
	h := testHub(t, 3)
	c := connected(h, newPlayer(), 256)
	h.Subscribe(c, 1, []string{"market:a", "market:b"})
	h.Subscribe(c, 2, []string{"market:c", "market:d"})
	h.Subscribe(c, 3, []string{"market:b", "market:c", "market:c"})

	got := drain(t, c)
	var replies []string
	for _, m := range got {
		if m.Type != "snapshot" {
			replies = append(replies, fmt.Sprintf("%d %s %s", *m.ID, m.Type, m.Code))
		}
	}
	if want := []string{"1 ack ", "2 error TOO_MANY_TOPICS", "3 ack "}; !reflect.DeepEqual(replies, want) {
		t.Errorf("the replies = %q, want %q", replies, want)
	}
	if len(c.topics) != 3 {
		t.Errorf("the connection has %d topics, want 3", len(c.topics))
	}
}

// A subscription refused with TOO_MANY_TOPICS takes none of its topics, not
// even those that would still fit under the limit: the client gets the error
// and nothing else, the subscription stays as it was, and a delta of a
// refused topic does not reach it.
func TestSubscribe_refusedTakesNone(t *testing.T) {
	tests := []struct {
		name string
		have int
		ask  []string
	}{
		{name: "two new topics, one place left", have: 199, ask: []string{"market:x", "market:y"}},
		{name: "a new topic beside one it has, at the limit", have: 200, ask: []string{"market:0", "market:x"}},
		{name: "the 201st topic", have: 200, ask: []string{"market:x"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := testHub(t, 200)
			c := connected(h, newPlayer(), 1024)
			var have []string
			for i := range tt.have {
				have = append(have, fmt.Sprintf("market:%d", i))
			}
			h.Subscribe(c, 1, have)
			drain(t, c)
			before := maps.Clone(c.topics)

			h.Subscribe(c, 2, tt.ask)
			got := drain(t, c)
			if len(got) != 1 || got[0].Type != "error" || got[0].Code != codeTooManyTopics || *got[0].ID != 2 {
				t.Fatalf("the answer = %+v, want the error TOO_MANY_TOPICS of 2 and nothing else", got)
			}
			if !reflect.DeepEqual(c.topics, before) {
				t.Errorf("the subscription changed: %d topics, want the %d it had", len(c.topics), len(before))
			}
			if _, kept := h.topics["market:x"]; kept {
				t.Error("the hub keeps the refused topic market:x")
			}
			if err := h.ApplyState(openState("sx", "ex", "x", "1.85", 1), position(0)); err != nil {
				t.Fatal(err)
			}
			if got := drain(t, c); len(got) != 0 {
				t.Errorf("a delta of the refused topic reached the client: %+v", got)
			}
		})
	}
}

// A topic the line does not know gets ack and an empty snapshot with seq 0.
func TestSubscribe_unknownTopic(t *testing.T) {
	h := testHub(t, 200)
	c := connected(h, newPlayer(), 256)
	h.Subscribe(c, 1, []string{"event:nowhere", "market:nowhere", "live"})
	got := drain(t, c)
	if len(got) != 4 {
		t.Fatalf("%d messages, want ack and three snapshots", len(got))
	}
	for _, m := range got[1:] {
		if m.Type != "snapshot" || m.Seq != 0 {
			t.Errorf("%s: %s with seq %d, want a snapshot with seq 0", m.Topic, m.Type, m.Seq)
		}
	}
	for _, want := range []string{`{"event_id":"nowhere","markets":[]}`, `{"market_id":"nowhere","selections":[]}`, `{"events":[]}`} {
		found := false
		for _, m := range got[1:] {
			found = found || string(m.Data) == want
		}
		if !found {
			t.Errorf("no snapshot %s among %+v", want, got[1:])
		}
	}
}

// The topic live gets the events that come into the line and those that
// leave it.
func TestApplyTombstone_live(t *testing.T) {
	h := testHub(t, 200)
	c := connected(h, newPlayer(), 256)
	h.Subscribe(c, 1, []string{"live"})
	drain(t, c)
	if err := h.ApplyState(openState("s1", "e9", "m9", "1.85", 1), position(0)); err != nil {
		t.Fatal(err)
	}
	added := drain(t, c)
	if err := h.ApplyTombstone("s1", position(1)); err != nil {
		t.Fatal(err)
	}
	removed := drain(t, c)
	if len(added) != 1 || string(added[0].Data) != `{"added":["e9"]}` || len(removed) != 1 || string(removed[0].Data) != `{"removed":["e9"]}` {
		t.Errorf("live got %+v, then %+v; want e9 added, then removed", added, removed)
	}
}
