package measure

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The view of the line is the last state of every selection the harness has
// read: what a bet is placed against, and what the catalog in Redis is
// compared with.
func TestLineView(t *testing.T) {
	view := newLineView()
	first := LineRecord{
		At: at(1000), Selection: "s1", Event: "e1", Market: "m1",
		Odds: "1.85", Status: open, Version: 1, FeedVersion: 1,
	}
	view.apply(first, at(1000))
	view.apply(LineRecord{
		At: at(2000), Selection: "s1", Event: "e1", Market: "m1",
		Odds: "2.10", Status: suspended, Version: 2, FeedVersion: 2,
	}, at(2000))
	view.apply(LineRecord{
		At: at(3000), Selection: "s2", Event: "e1", Market: "m1",
		Odds: "1.50", Status: open, Version: 1, FeedVersion: 1,
	}, at(3000))

	t.Run("the last state of a selection stands", func(t *testing.T) {
		if got := view.states["s1"]; got.Odds != "2.10" || got.Status != suspended || got.Version != 2 {
			t.Errorf("the state of s1 = %+v, want the odds 2.10, suspended, version 2", got)
		}
		if len(view.states) != 2 || len(view.ids) != 2 {
			t.Errorf("the view holds %d states and %d ids, want 2 and 2", len(view.states), len(view.ids))
		}
	})

	t.Run("a bet picks a selection of the view", func(t *testing.T) {
		picked := map[string]bool{}
		for range 100 {
			state, found := view.pick()
			if !found {
				t.Fatal("pick found nothing in a view of two selections")
			}
			picked[state.Selection] = true
		}
		if len(picked) != 2 {
			t.Errorf("100 picks found %v, want both selections", picked)
		}
	})

	t.Run("the statuses are counted", func(t *testing.T) {
		want := map[linev1.MarketStatus]int{open: 1, suspended: 1}
		if got := view.counted(); !reflect.DeepEqual(got, want) {
			t.Errorf("counted = %v, want %v", got, want)
		}
	})

	t.Run("a tombstone takes the selection out", func(t *testing.T) {
		view.apply(tombstone(4000, "s1"), at(4000))
		if _, found := view.states["s1"]; found {
			t.Error("s1 is still in the view after its tombstone")
		}
		if len(view.ids) != 1 || view.ids[0] != "s2" {
			t.Errorf("the ids of the view are %v, want only s2", view.ids)
		}
		// A tombstone of a selection the view never had changes nothing.
		view.apply(tombstone(5000, "s9"), at(5000))
		if len(view.states) != 1 {
			t.Errorf("the view holds %d states, want 1", len(view.states))
		}
	})

	t.Run("an empty view has nothing to bet on", func(t *testing.T) {
		empty := newLineView()
		if state, found := empty.pick(); found {
			t.Errorf("pick = %+v in an empty view, want nothing", state)
		}
	})
}

// The catalog the line asks for: its matches with their markets, the status
// of every market and its selections.
func TestLineView_catalog(t *testing.T) {
	tests := []struct {
		name    string
		records []LineRecord
		want    map[string]CatalogMatch
	}{
		{
			name: "a market is open while one of its selections is",
			records: []LineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: open, Version: 1},
				{Selection: "s2", Event: "e1", Market: "m1", Status: suspended, Version: 1},
			},
			want: map[string]CatalogMatch{"e1": {"m1": {Status: open, Selections: []string{"s1", "s2"}}}},
		},
		{
			name: "a market is suspended when none of its selections is open",
			records: []LineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: suspended, Version: 1},
				{Selection: "s2", Event: "e1", Market: "m1", Status: suspended, Version: 1},
			},
			want: map[string]CatalogMatch{"e1": {"m1": {Status: suspended, Selections: []string{"s1", "s2"}}}},
		},
		{
			name: "a market whose result came is closed",
			records: []LineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: closed, Version: 2},
				{Selection: "s2", Event: "e1", Market: "m1", Status: open, Version: 1},
			},
			want: map[string]CatalogMatch{"e1": {"m1": {Status: closed, Selections: []string{"s1", "s2"}}}},
		},
		{
			name: "the markets of a match and the matches of the line stand apart",
			records: []LineRecord{
				{Selection: "s1", Event: "e1", Market: "m1", Status: open, Version: 1},
				{Selection: "s2", Event: "e1", Market: "m2", Status: suspended, Version: 1},
				{Selection: "s3", Event: "e2", Market: "m1", Status: open, Version: 1},
			},
			want: map[string]CatalogMatch{
				"e1": {
					"m1": {Status: open, Selections: []string{"s1"}},
					"m2": {Status: suspended, Selections: []string{"s2"}},
				},
				"e2": {"m1": {Status: open, Selections: []string{"s3"}}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			view := newLineView()
			for _, record := range tt.records {
				view.apply(record, at(1000))
			}
			if got := view.catalog(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("catalog = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// At the end of a run the catalog in Redis must hold the line, down to the
// status of every market and the set of its selections.
func TestCompareCatalogs(t *testing.T) {
	line := map[string]CatalogMatch{
		"e1": {
			"m1": {Status: open, Selections: []string{"s1", "s2"}},
			"m2": {Status: closed, Selections: []string{"s3"}},
		},
		"e2": {"m1": {Status: suspended, Selections: []string{"s4"}}},
	}
	// inRedis is the line with one entry changed by change.
	inRedis := func(change func(map[string]CatalogMatch)) map[string]CatalogMatch {
		copied := map[string]CatalogMatch{}
		for id, match := range line {
			markets := CatalogMatch{}
			for marketID, market := range match {
				markets[marketID] = catalogMarket{Status: market.Status, Selections: slices.Clone(market.Selections)}
			}
			copied[id] = markets
		}
		change(copied)
		return copied
	}

	tests := []struct {
		name string
		got  map[string]CatalogMatch
		want string
	}{
		{name: "the catalog holds the line", got: inRedis(func(map[string]CatalogMatch) {})},
		{
			name: "a match is missing",
			got:  inRedis(func(c map[string]CatalogMatch) { delete(c, "e2") }),
			want: "the catalog has no match e2",
		},
		{
			name: "a match is there and the line does not have it",
			got: inRedis(func(c map[string]CatalogMatch) {
				c["e9"] = CatalogMatch{"m1": {Status: open, Selections: []string{"s9"}}}
			}),
			want: "the catalog has the match e9, which the line does not",
		},
		{
			name: "a market is missing",
			got:  inRedis(func(c map[string]CatalogMatch) { delete(c["e1"], "m2") }),
			want: "the catalog has no market m2 of the match e1",
		},
		{
			name: "a market is there and the line does not have it",
			got: inRedis(func(c map[string]CatalogMatch) {
				c["e1"]["m9"] = catalogMarket{Status: open, Selections: []string{"s9"}}
			}),
			want: "the catalog has the market m9 of the match e1, which the line does not",
		},
		{
			name: "a status differs",
			got: inRedis(func(c map[string]CatalogMatch) {
				c["e2"]["m1"] = catalogMarket{Status: open, Selections: []string{"s4"}}
			}),
			want: "the market m1 of the match e2 is MARKET_STATUS_OPEN in the catalog and MARKET_STATUS_SUSPENDED in the line",
		},
		{
			name: "a set of selections differs",
			got: inRedis(func(c map[string]CatalogMatch) {
				c["e1"]["m1"] = catalogMarket{Status: open, Selections: []string{"s1"}}
			}),
			want: "the market m1 of the match e1 has the selections s1 in the catalog and s1, s2 in the line",
		},
		{
			name: "an empty catalog is every match missing",
			got:  map[string]CatalogMatch{},
			want: "the catalog has no match e1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CompareCatalogs(line, tt.got)
			if tt.want == "" {
				if len(got) != 0 {
					t.Errorf("compareCatalogs = %v, want no mismatch", got)
				}
				return
			}
			if len(got) == 0 || got[0] != tt.want {
				t.Errorf("compareCatalogs = %v, want it to begin with %q", got, tt.want)
			}
		})
	}

	t.Run("an empty line and an empty catalog agree", func(t *testing.T) {
		if got := CompareCatalogs(map[string]CatalogMatch{}, map[string]CatalogMatch{}); len(got) != 0 {
			t.Errorf("compareCatalogs = %v, want no mismatch", got)
		}
	})
}

// The catalog follows the line by up to one sync, so a match the harness has
// just read a message about is left out of the comparison on both sides.
func TestLineView_settling(t *testing.T) {
	view := newLineView()
	now := at(100_000)
	// e1 changed three seconds ago, e2 a moment ago.
	view.apply(LineRecord{Selection: "s1", Event: "e1", Market: "m1", Status: open, Version: 1}, now.Add(-3*time.Second))
	view.apply(LineRecord{Selection: "s2", Event: "e2", Market: "m1", Status: open, Version: 1}, now.Add(-100*time.Millisecond))

	settling := view.settling(now, 2*time.Second)
	if want := map[string]bool{"e2": true}; !reflect.DeepEqual(settling, want) {
		t.Fatalf("settling = %v, want %v", settling, want)
	}
	wanted := Settled(view.catalog(), settling)
	if len(wanted) != 1 || wanted["e1"] == nil {
		t.Fatalf("the matches to judge are %v, want only e1", wanted)
	}
	// Redis holds e1 as the line has it and e2 not at all: the match that is
	// still settling is no mismatch.
	ofRedis := map[string]CatalogMatch{"e1": {"m1": {Status: open, Selections: []string{"s1"}}}}
	if got := CompareCatalogs(wanted, Settled(ofRedis, settling)); len(got) != 0 {
		t.Errorf("compareCatalogs = %v, want no mismatch while e2 is settling", got)
	}

	// A match removed from the line a moment ago is settling as well: its
	// entry is still in Redis until the next sync.
	view.apply(tombstone(100_000, "s2"), now)
	settling = view.settling(now, 2*time.Second)
	withEntry := map[string]CatalogMatch{
		"e1": {"m1": {Status: open, Selections: []string{"s1"}}},
		"e2": {"m1": {Status: open, Selections: []string{"s2"}}},
	}
	if got := CompareCatalogs(Settled(view.catalog(), settling), Settled(withEntry, settling)); len(got) != 0 {
		t.Errorf("compareCatalogs = %v, want no mismatch while the match that left is settling", got)
	}
	// Once it has settled, the entry Redis kept is a mismatch.
	later := now.Add(3 * time.Second)
	settled := view.settling(later, 2*time.Second)
	if got := CompareCatalogs(view.catalog(), withEntry); len(settled) != 0 || len(got) != 1 ||
		!strings.Contains(got[0], "the catalog has the match e2") {
		t.Errorf("compareCatalogs = %v (settling %v), want the entry of e2 named", got, settled)
	}
}
