package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
)

// standInNames answers GET /catalog/selections as BFF does, from the names
// it is given: a selection by its id, with the match it names, and the
// names of those matches it has. refuse answers that many first requests
// with the status given instead.
type standInNames struct {
	selections map[string]string
	matches    map[string]bool
	refuse     int
	status     int

	mu       sync.Mutex
	requests []int
}

func (s *standInNames) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ids := strings.Split(r.URL.Query().Get("ids"), ",")
	s.mu.Lock()
	s.requests = append(s.requests, len(ids))
	refused := len(s.requests) <= s.refuse
	s.mu.Unlock()
	if r.URL.Path != "/catalog/selections" || len(ids) > namesAtOnce {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if refused {
		w.WriteHeader(s.status)
		return
	}
	answer := map[string]map[string]any{"selections": {}, "events": {}}
	for _, id := range ids {
		match, has := s.selections[id]
		if !has {
			continue
		}
		answer["selections"][id] = map[string]string{"event_id": match, "selection_kind": "home"}
		if s.matches[match] {
			answer["events"][match] = map[string]string{"sport": "football"}
		}
	}
	_ = json.NewEncoder(w).Encode(answer)
}

// recordsOfMatches are the states of line.odds of matches of perMatch
// selections each, with a tombstone of every selection after its state.
func recordsOfMatches(matches, perMatch int) ([]lineRecord, map[string]string) {
	var records []lineRecord
	matchOf := map[string]string{}
	for range matches {
		match := uuid.Must(uuid.NewV7()).String()
		for range perMatch {
			selection := uuid.Must(uuid.NewV7()).String()
			matchOf[selection] = match
			records = append(records,
				lineRecord{Selection: selection, Event: match, Version: 1},
				lineRecord{Selection: selection, Tombstone: true})
		}
	}
	return records, matchOf
}

// The harness asks BFF for the names of every selection of the run, a
// hundred at a time, and counts what it does not give: a selection without
// its name or named with another match, and a match without its own. A 429
// is asked again; another refusal fails the check.
func TestNamesMissing(t *testing.T) {
	tests := []struct {
		name string
		// change spoils the names BFF has; matchOf are those of the run.
		change       func(names *standInNames, matchOf map[string]string)
		refuse       int
		status       int
		wantMissing  int
		wantErr      string
		wantRequests int
	}{
		{name: "every name there", wantRequests: 3},
		{name: "a selection without its name", change: func(n *standInNames, matchOf map[string]string) {
			for selection := range matchOf {
				delete(n.selections, selection)
				return
			}
		}, wantMissing: 1, wantRequests: 3},
		{name: "a selection named with another match", change: func(n *standInNames, matchOf map[string]string) {
			for selection := range matchOf {
				n.selections[selection] = uuid.Must(uuid.NewV7()).String()
				return
			}
		}, wantMissing: 1, wantRequests: 3},
		{name: "a match without its name", change: func(n *standInNames, matchOf map[string]string) {
			for _, match := range matchOf {
				delete(n.matches, match)
				return
			}
		}, wantMissing: 1, wantRequests: 3},
		{name: "one 429 asked again", refuse: 1, status: http.StatusTooManyRequests, wantRequests: 4},
		{name: "a refusal of another kind", refuse: 1, status: http.StatusServiceUnavailable, wantErr: "status 503", wantRequests: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// 25 matches of 10 selections: three requests of at most 100.
			records, matchOf := recordsOfMatches(25, 10)
			names := &standInNames{selections: map[string]string{}, matches: map[string]bool{}, refuse: tt.refuse, status: tt.status}
			for selection, match := range matchOf {
				names.selections[selection], names.matches[match] = match, true
			}
			if tt.change != nil {
				tt.change(names, matchOf)
			}
			bff := httptest.NewServer(names)
			defer bff.Close()

			missing, asked, err := namesMissing(context.Background(), bff.Client(), bff.URL, records)
			switch {
			case tt.wantErr != "":
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("namesMissing error = %v, want one with %q", err, tt.wantErr)
				}
			case err != nil:
				t.Fatal(err)
			case missing != tt.wantMissing || asked != 250:
				t.Errorf("namesMissing = %d missing of %d asked, want %d of 250", missing, asked, tt.wantMissing)
			}
			if got := len(names.requests); got != tt.wantRequests {
				t.Errorf("%d requests of %v ids, want %d", got, names.requests, tt.wantRequests)
			}
			for _, ids := range names.requests {
				if ids > namesAtOnce {
					t.Errorf("a request asked for %d ids, more than %d", ids, namesAtOnce)
				}
			}
		})
	}
}
