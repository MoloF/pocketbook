package line

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

const (
	statusOpen      = linev1.MarketStatus_MARKET_STATUS_OPEN
	statusSuspended = linev1.MarketStatus_MARKET_STATUS_SUSPENDED
	statusClosed    = linev1.MarketStatus_MARKET_STATUS_CLOSED
)

func state(selection, event, market, odds string, status linev1.MarketStatus, version int64) *linev1.LineUpdated {
	return &linev1.LineUpdated{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version},
		SelectionId: selection, EventId: event, MarketId: market, Odds: odds, MarketStatus: status,
	}
}

func at(offset int64) Position {
	return Position{Partition: 0, Offset: offset, Written: time.Now(), End: offset + 1}
}

// A state is applied over an older version only, and the views follow the
// selections, their markets and their events.
func TestApply(t *testing.T) {
	line := New(time.Now)
	steps := []struct {
		name        string
		update      *linev1.LineUpdated
		wantChanged bool
		wantLive    *bool
	}{
		{name: "the first state", update: state("s1", "e1", "m1", "1.85", statusOpen, 1), wantChanged: true, wantLive: ptr(true)},
		{name: "a second selection", update: state("s2", "e1", "m1", "2.10", statusOpen, 1), wantChanged: true},
		{name: "a repeat", update: state("s1", "e1", "m1", "1.85", statusOpen, 1)},
		{name: "a newer version", update: state("s1", "e1", "m1", "1.90", statusSuspended, 2), wantChanged: true},
		{name: "an older version after it", update: state("s1", "e1", "m1", "1.50", statusOpen, 1)},
		{name: "another market of the event", update: state("s3", "e1", "m2", "3.00", statusClosed, 1), wantChanged: true},
	}
	for i, step := range steps {
		c, changed, err := line.Apply(step.update, at(int64(i)))
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if changed != step.wantChanged {
			t.Errorf("%s: changed = %v, want %v", step.name, changed, step.wantChanged)
		}
		if step.wantLive != nil && (!c.liveChanged || c.live != *step.wantLive) {
			t.Errorf("%s: live changed %v to %v, want to %v", step.name, c.liveChanged, c.live, *step.wantLive)
		}
	}
	want := EventSnapshot{EventID: "e1", Markets: []MarketSnapshot{
		{MarketID: "m1", Selections: []SelectionView{
			{SelectionID: "s1", Odds: "1.90", Status: "suspended", Version: 2},
			{SelectionID: "s2", Odds: "2.10", Status: "open", Version: 1},
		}},
		{MarketID: "m2", Selections: []SelectionView{{SelectionID: "s3", Odds: "3.00", Status: "closed", Version: 1}}},
	}}
	if got := line.eventView("e1"); !reflect.DeepEqual(got, want) {
		t.Errorf("the view of e1 = %+v, want %+v", got, want)
	}
	if got := line.liveView(); !reflect.DeepEqual(got, LiveSnapshot{Events: []string{"e1"}}) {
		t.Errorf("live = %v, want e1", got)
	}
	if got := line.Selections(); got != 3 {
		t.Errorf("%d selections, want 3", got)
	}
}

func ptr[T any](v T) *T { return &v }

// An event leaves live when its last open or suspended selection closes or
// goes, and the line forgets what the tombstones take out.
func TestRemove(t *testing.T) {
	line := New(time.Now)
	for i, update := range []*linev1.LineUpdated{
		state("s1", "e1", "m1", "1.85", statusOpen, 1),
		state("s2", "e1", "m1", "2.10", statusOpen, 1),
	} {
		if _, _, err := line.Apply(update, at(int64(i))); err != nil {
			t.Fatal(err)
		}
	}
	c, _, err := line.Apply(state("s1", "e1", "m1", "1.85", statusClosed, 2), at(2))
	if err != nil || c.liveChanged {
		t.Fatalf("the close of one of two selections: live changed %v, err %v; want e1 still live", c.liveChanged, err)
	}
	c, changed, err := line.Remove("s2", at(3))
	if err != nil || !changed || !c.removed || !c.liveChanged || c.live {
		t.Fatalf("the tombstone of the last open selection = %+v, changed %v, err %v; want it removed and e1 out of live", c, changed, err)
	}
	if _, changed, err := line.Remove("s2", at(4)); err != nil || changed {
		t.Errorf("a tombstone of a selection the line has not: changed %v, err %v; want nothing", changed, err)
	}
	if _, _, err := line.Remove("s1", at(5)); err != nil {
		t.Fatal(err)
	}
	if line.Selections() != 0 || len(line.markets) != 0 || len(line.events) != 0 || len(line.open) != 0 {
		t.Errorf("the line after the tombstones: %d selections, %d markets, %d events, %d live; want nothing",
			line.Selections(), len(line.markets), len(line.events), len(line.open))
	}
	if got := line.eventView("e1"); len(got.Markets) != 0 {
		t.Errorf("the view of a gone event = %+v, want no market", got)
	}
}

// A message that is no state the line can keep is refused and changes
// nothing, but counts as read.
func TestApply_invalid(t *testing.T) {
	tests := []struct {
		name   string
		update *linev1.LineUpdated
	}{
		{name: "no selection", update: state("", "e1", "m1", "1.85", statusOpen, 1)},
		{name: "no event", update: state("s1", "", "m1", "1.85", statusOpen, 1)},
		{name: "no market", update: state("s1", "e1", "", "1.85", statusOpen, 1)},
		{name: "version 0", update: state("s1", "e1", "m1", "1.85", statusOpen, 0)},
		{name: "no status", update: state("s1", "e1", "m1", "1.85", linev1.MarketStatus_MARKET_STATUS_UNSPECIFIED, 1)},
		{name: "odds that are no number", update: state("s1", "e1", "m1", "high", statusOpen, 1)},
		{name: "an id that is no id", update: state("s 1", "e1", "m1", "1.85", statusOpen, 1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			line := New(time.Now)
			line.StartFrom(map[int32]int64{0: 1})
			_, changed, err := line.Apply(tt.update, at(0))
			if !errors.Is(err, ErrInvalidState) || changed {
				t.Fatalf("Apply = changed %v, %v; want ErrInvalidState", changed, err)
			}
			if line.Selections() != 0 {
				t.Errorf("the line holds %d selections", line.Selections())
			}
			if !line.IsReady() {
				t.Error("the refused message did not count as read")
			}
		})
	}

	line := New(time.Now)
	if _, _, err := line.Apply(state("s1", "e1", "m1", "1.85", statusOpen, 1), at(0)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := line.Apply(state("s1", "e2", "m1", "1.85", statusOpen, 2), at(1)); !errors.Is(err, ErrInvalidState) {
		t.Errorf("a selection that moves to another event: %v, want ErrInvalidState", err)
	}
}

// The line is ready once its reader has come to the ends the partitions had
// at the start, and not before; a partition that was empty is not waited
// for.
func TestReady(t *testing.T) {
	line := New(time.Now)
	line.Skip(Position{Partition: 0, Offset: 4, End: 10})
	if line.IsReady() {
		t.Fatal("ready before the ends are known")
	}
	line.StartFrom(map[int32]int64{0: 10, 1: 3})
	line.Skip(Position{Partition: 1, Offset: 2, End: 3})
	if line.IsReady() {
		t.Fatal("ready with partition 0 read to 5 of 10")
	}
	line.Skip(Position{Partition: 0, Offset: 9, End: 12})
	select {
	case <-line.Ready():
	default:
		t.Fatal("not ready at the ends of the start")
	}
}

// The lag is that of the partition furthest behind, counted from when its
// last message was written, and zero at the end of every partition.
func TestLag(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	line := New(func() time.Time { return now })
	line.Skip(Position{Partition: 0, Offset: 0, Written: now.Add(-3 * time.Second), End: 5})
	line.Skip(Position{Partition: 1, Offset: 7, Written: now.Add(-time.Hour), End: 8})
	if got := line.Lag(); got != 3*time.Second {
		t.Errorf("lag = %s, want 3s of partition 0; partition 1 is at its end", got)
	}
	line.Skip(Position{Partition: 0, Offset: 4, Written: now, End: 5})
	if got := line.Lag(); got != 0 {
		t.Errorf("lag at the end = %s, want 0", got)
	}
}

// The selections' changes are told to their event's and market's topics, and
// to live's when the event comes or goes; a removed selection comes as
// removed.
func TestDeltas(t *testing.T) {
	line := New(time.Now)
	c, _, err := line.Apply(state("s1", "e1", "m1", "1.85", statusOpen, 1), at(0))
	if err != nil {
		t.Fatal(err)
	}
	selection := SelectionsDelta{Selections: []SelectionView{{SelectionID: "s1", MarketID: "m1", Odds: "1.85", Status: "open", Version: 1}}}
	want := []Delta{
		{Topic: "event:e1", Item: "s1", Data: selection},
		{Topic: "market:m1", Item: "s1", Data: selection},
		{Topic: "live", Item: "e1", Data: LiveDelta{Added: []string{"e1"}}},
	}
	if got := c.Deltas(); !reflect.DeepEqual(got, want) {
		t.Errorf("the deltas of a new live selection = %+v, want %+v", got, want)
	}

	c, _, err = line.Remove("s1", at(1))
	if err != nil {
		t.Fatal(err)
	}
	removed := SelectionsDelta{Selections: []SelectionView{{SelectionID: "s1", MarketID: "m1", Removed: true}}}
	want = []Delta{
		{Topic: "event:e1", Item: "s1", Data: removed},
		{Topic: "market:m1", Item: "s1", Data: removed},
		{Topic: "live", Item: "e1", Data: LiveDelta{Removed: []string{"e1"}}},
	}
	if got := c.Deltas(); !reflect.DeepEqual(got, want) {
		t.Errorf("the deltas of a tombstone = %+v, want %+v", got, want)
	}
}
