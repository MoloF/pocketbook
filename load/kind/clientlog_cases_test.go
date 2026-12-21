package main

import (
	"strings"
	"testing"
	"time"
)

// A line of the client that does not read as the client prints it is an
// error, never a bet, page or event read in part; a line without the
// client's prefix is no line of the client's.
func TestClientLog_malformed(t *testing.T) {
	tests := []struct {
		line     string
		isClient bool
		wantErr  string
	}{
		{line: "KIND_LOAD_BET ", isClient: true, wantErr: "want key:start:took:answer"},
		{line: "KIND_LOAD_BET run-bet-1-1:1000:20", isClient: true, wantErr: "want key:start:took:answer"},
		{line: "KIND_LOAD_BET run-bet-1-1:soon:20:accepted", isClient: true, wantErr: "a time of the client"},
		{line: "KIND_LOAD_BET run-bet-1-1:1000:fast:accepted", isClient: true, wantErr: "an attempt of a bet"},
		{line: "KIND_LOAD_BET run-bet-1-1:1000:20:accepted,", isClient: true, wantErr: "want key:start:took:answer"},
		{line: "KIND_LOAD_BET run-bet-1-1:1000:20:no_answer,run-bet-1-1:2000:5", isClient: true, wantErr: "want key:start:took:answer"},
		{line: "KIND_LOAD_PAGE 1000", isClient: true, wantErr: "want its time and its status"},
		{line: "KIND_LOAD_PAGE 1000 200 GET", isClient: true, wantErr: "want its time and its status"},
		{line: "KIND_LOAD_PAGE soon 200", isClient: true, wantErr: "a time of the client"},
		{line: "KIND_LOAD_WS 1000", isClient: true, wantErr: "want its time, its kind and its code"},
		{line: "KIND_LOAD_WS 1000 close 1001 again", isClient: true, wantErr: "want its time, its kind and its code"},
		{line: "KIND_LOAD_WS soon open", isClient: true, wantErr: "a time of the client"},
		{line: "KIND_LOAD_BETS run-bet-1-1:1000:20:accepted"},
		{line: "  KIND_LOAD_BET run-bet-1-1:1000:20:accepted"},
		{line: "KIND_LOAD_UNANSWERED run-bet-1-1"},
	}
	for _, tt := range tests {
		t.Run(tt.line, func(t *testing.T) {
			var c clientLog
			isClient, err := c.add(tt.line)
			if isClient != tt.isClient {
				t.Errorf("read as the client's: %v, want %v", isClient, tt.isClient)
			}
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Errorf("error %v, want one that says %q", err, tt.wantErr)
			}
			if len(c.Bets)+len(c.Pages)+len(c.Sockets) != 0 {
				t.Errorf("read %+v from a line that is not one", c)
			}
		})
	}
}

// One line is one logical bet with all its attempts: their keys once each,
// the answer of the last, and whether a retry got the answer the first
// attempt did not.
func TestLogicalBet_attempts(t *testing.T) {
	tests := []struct {
		line      string
		keys      int
		answer    string
		byRetry   bool
		only503   bool
		firstTook time.Duration
	}{
		{line: "k:1000:12:accepted", keys: 1, answer: "accepted", firstTook: 12 * time.Millisecond},
		{line: "k:1000:12000:no_answer,k:12250:30:accepted", keys: 1, answer: "accepted", byRetry: true, firstTook: 12 * time.Second},
		{line: "k:1000:5:IN_PROGRESS,k:1255:8:accepted", keys: 1, answer: "accepted", byRetry: true, firstTook: 5 * time.Millisecond},
		{line: "k:1000:2:status_503,k:1252:2:status_503,k:1754:2:MARKET_SUSPENDED", keys: 1, answer: "MARKET_SUSPENDED", byRetry: true, firstTook: 2 * time.Millisecond},
		{line: "k:1000:2:status_503,k:1252:2:status_503", keys: 1, answer: "status_503", only503: true, firstTook: 2 * time.Millisecond},
		{line: "k:1000:12000:no_answer,k:12250:2:status_503", keys: 1, answer: "status_503"},
		{line: "k:1000:12000:no_answer,k-again:12250:30:accepted", keys: 2, answer: "accepted", byRetry: true},
		{line: "k:1000:3:INSUFFICIENT_FUNDS", keys: 1, answer: "INSUFFICIENT_FUNDS"},
		{line: "-:1000:0:catalog_502", answer: "catalog_502"},
	}
	for _, tt := range tests {
		t.Run(tt.line, func(t *testing.T) {
			bet, err := parseBetLine(tt.line)
			if err != nil {
				t.Fatal(err)
			}
			if len(bet.keys()) != tt.keys || bet.answer() != tt.answer || bet.answeredByRetry() != tt.byRetry || bet.onlyRefusedFor("status_503") != tt.only503 {
				t.Errorf("keys %v, answer %s, by a retry %v, only 503 %v; want %d keys, %s, %v, %v",
					bet.keys(), bet.answer(), bet.answeredByRetry(), bet.onlyRefusedFor("status_503"), tt.keys, tt.answer, tt.byRetry, tt.only503)
			}
			if tt.firstTook != 0 && bet.Attempts[0].Took != tt.firstTook {
				t.Errorf("the first attempt took %s, want %s", bet.Attempts[0].Took, tt.firstTook)
			}
		})
	}
}

// The phase of a moment: before the fault's start, during it up to the
// return, after the return; each boundary belongs to the phase it opens.
// With the stand never returned all from the fault on is during it, and
// with no fault made all is before it.
func TestTimeline_phaseOf(t *testing.T) {
	start := time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
	tl := timeline{FaultStart: start.Add(time.Minute), Returned: start.Add(3 * time.Minute)}
	unreturned := timeline{FaultStart: tl.FaultStart}
	tests := []struct {
		tl   timeline
		at   time.Time
		want string
	}{
		{tl: tl, at: tl.FaultStart.Add(-time.Millisecond), want: phaseBefore},
		{tl: tl, at: tl.FaultStart, want: phaseDuring},
		{tl: tl, at: tl.Returned.Add(-time.Millisecond), want: phaseDuring},
		{tl: tl, at: tl.Returned, want: phaseAfter},
		{tl: unreturned, at: tl.FaultStart.Add(-time.Millisecond), want: phaseBefore},
		{tl: unreturned, at: start.Add(time.Hour), want: phaseDuring},
		{tl: timeline{}, at: start.Add(time.Hour), want: phaseBefore},
	}
	for _, tt := range tests {
		if got := tt.tl.phaseOf(tt.at); got != tt.want {
			t.Errorf("phase at %s of %+v = %s, want %s", tt.at.Sub(start), tt.tl, got, tt.want)
		}
	}
}

// The tail of 503 counts from the pods' readiness; with none seen, from the
// return, and it says so; a stand never returned has no tail at all, not
// one counted from the year 1.
func TestViewOf_tailWithoutReady(t *testing.T) {
	start := time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
	refused := clientLog{Bets: []logicalBet{{Attempts: []attempt{{Key: "a", At: start.Add(200 * time.Second), Answer: "status_503"}}}}}
	tests := []struct {
		name       string
		tl         timeline
		wantS      float64
		fromReturn bool
	}{
		{name: "ready", tl: timeline{FaultStart: start, Returned: start.Add(180 * time.Second), Ready: start.Add(190 * time.Second)}, wantS: 10},
		{name: "returned, never ready", tl: timeline{FaultStart: start, Returned: start.Add(180 * time.Second)}, wantS: 20, fromReturn: true},
		{name: "never returned", tl: timeline{FaultStart: start}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := viewOf(refused, tt.tl)
			if v.Tail503S != tt.wantS || v.Tail503FromReturn != tt.fromReturn {
				t.Errorf("tail %v s, from the return %v; want %v s, %v", v.Tail503S, v.Tail503FromReturn, tt.wantS, tt.fromReturn)
			}
			var b strings.Builder
			scenarioSection(&b, &scenarioResult{Timeline: tt.tl, Client: v})
			if line := "after the return\n"; tt.fromReturn != strings.Contains(b.String(), "The last 503 came 20.0 s "+line) {
				t.Errorf("the report reads:\n%s", b.String())
			}
			if tt.wantS == 0 && strings.Contains(b.String(), "The last 503") {
				t.Errorf("a stand never returned has a tail:\n%s", b.String())
			}
			if tt.wantS > 0 && !tt.fromReturn && !strings.Contains(b.String(), "The last 503 came 10.0 s after the pods were ready again") {
				t.Errorf("the report reads:\n%s", b.String())
			}
		})
	}
}

// A logical bet counts once, in the phase it began in, with its last
// answer; its attempts count each in its own phase. A bet answered by a
// retry counts once it began with the fault, and the tail of 503 is
// measured from the moment the pods were ready, not from the return.
func TestViewOf_phases(t *testing.T) {
	start := time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
	at := func(s float64) time.Time { return start.Add(time.Duration(s * float64(time.Second))) }
	tl := timeline{FaultStart: at(60), Returned: at(180), Ready: at(200)}
	c := clientLog{Bets: []logicalBet{
		// Begun before the fault, answered by a retry during it.
		{Attempts: []attempt{{Key: "a", At: at(59.9), Took: 12 * time.Second, Answer: "no_answer"}, {Key: "a", At: at(72), Answer: "accepted"}}},
		// Begun as the fault began.
		{Attempts: []attempt{{Key: "b", At: at(60), Took: 12 * time.Second, Answer: "no_answer"}, {Key: "b", At: at(72.25), Answer: "accepted"}}},
		// Refused with 503 through the return, then accepted.
		{Attempts: []attempt{{Key: "c", At: at(179), Answer: "status_503"}, {Key: "c", At: at(195), Answer: "status_503"}, {Key: "c", At: at(203.5), Answer: "status_503"}, {Key: "c", At: at(207), Answer: "accepted"}}},
		// Only 503 to its last attempt: no answer of the stand.
		{Attempts: []attempt{{Key: "d", At: at(100), Answer: "no_answer"}, {Key: "d", At: at(112), Answer: "status_503"}}},
	}}
	v := viewOf(c, tl)
	wantBets := map[string]map[string]int{phaseBefore: {"accepted": 1}, phaseDuring: {"accepted": 2, "status_503": 1}}
	wantAttempts := map[string]map[string]int{
		phaseBefore: {"no_answer": 1},
		phaseDuring: {"accepted": 2, "no_answer": 2, "status_503": 2},
		phaseAfter:  {"status_503": 2, "accepted": 1},
	}
	for _, check := range []struct {
		what      string
		got, want map[string]map[string]int
	}{{"bets", v.Bets, wantBets}, {"attempts", v.Attempts, wantAttempts}} {
		for _, phase := range phaseOrder {
			for answer, n := range check.want[phase] {
				if check.got[phase][answer] != n {
					t.Errorf("%s %s %s = %d, want %d", check.what, phase, answer, check.got[phase][answer], n)
				}
			}
			if len(check.got[phase]) != len(check.want[phase]) {
				t.Errorf("%s %s = %v, want %v", check.what, phase, check.got[phase], check.want[phase])
			}
		}
	}
	if v.AnsweredByRetry != 2 {
		t.Errorf("answered by a retry since the fault: %d, want 2: b, and c", v.AnsweredByRetry)
	}
	if v.Tail503S != 3.5 {
		t.Errorf("the tail of 503 is %v s, want 3.5: the last 503 after the pods were ready", v.Tail503S)
	}
}

// A kill catches a bet whose first attempt went out before the new pod was
// ready and had no answer before the kill; the answer at the very moment of
// the kill did not come before it.
func TestCaughtBy_bounds(t *testing.T) {
	kill := time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
	back := kill.Add(8 * time.Second)
	tests := []struct {
		name  string
		sent  time.Duration // from the kill
		took  time.Duration
		match bool
	}{
		{name: "answered at the kill", sent: -20 * time.Millisecond, took: 20 * time.Millisecond, match: true},
		{name: "answered a moment before", sent: -20 * time.Millisecond, took: 19 * time.Millisecond},
		{name: "sent a moment before the pod was back", sent: 8*time.Second - time.Millisecond, took: 12 * time.Second, match: true},
		{name: "sent as the pod was back", sent: 8 * time.Second, took: 12 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bet := logicalBet{Attempts: []attempt{{At: kill.Add(tt.sent), Took: tt.took}}}
			if got := caughtBy(bet, kill, back); got != tt.match {
				t.Errorf("caught = %v, want %v", got, tt.match)
			}
		})
	}
}

// The summary keeps what the client of a scenario printed beside the keys
// with no answer, and the size of the log; a broken line of the client
// fails the reading rather than drop a bet unseen.
func TestReadSummary_client(t *testing.T) {
	summary := summaryPrefix + `{"metrics": {}, "setup_data": {"setupEnd": 1790000000000}}` + "\n"
	log := "KIND_LOAD_BET run-bet-1-1:1000:12000:no_answer,run-bet-1-1:13250:20:accepted\n" +
		"KIND_LOAD_PAGE 2000 503\n" + "KIND_LOAD_WS 3000 refused handshake_probe_504\n" + unansweredPrefix + "run-bet-2-1\n" + summary
	s, err := readSummary(log)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Client.Bets) != 1 || len(s.Client.Pages) != 1 || len(s.Client.Sockets) != 1 || len(s.Unanswered) != 1 {
		t.Errorf("read %d bets, %d pages, %d events, %d keys with no answer; want one each", len(s.Client.Bets), len(s.Client.Pages), len(s.Client.Sockets), len(s.Unanswered))
	}
	if s.LogBytes != len(log) {
		t.Errorf("the log read is %d bytes, want %d", s.LogBytes, len(log))
	}
	if _, err := readSummary("KIND_LOAD_BET run-bet-1-1:1000:accepted\n" + summary); err == nil || !strings.Contains(err.Error(), "an attempt of a bet") {
		t.Errorf("a broken bet read with %v, want an error that names it", err)
	}
}
