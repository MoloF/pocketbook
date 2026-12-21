package main

import (
	"strings"
	"testing"
	"time"
)

// The lines of a scenario's client are read into logical bets, pages and
// WebSocket events; a broken line is an error, and other lines are not
// the client's.
func TestClientLog_add(t *testing.T) {
	var c clientLog
	lines := []string{
		"KIND_LOAD_BET run-bet-1-1:1000:2000:no_answer,run-bet-1-1:3250:40:accepted",
		"KIND_LOAD_BET -:5000:0:signin_5xx",
		"KIND_LOAD_PAGE 6000 503",
		"KIND_LOAD_WS 7000 close 1001",
		"KIND_LOAD_WS 8000 refused handshake_502",
		"KIND_LOAD_WS 9000 open",
		"KIND_LOAD_SUMMARY {}",
	}
	for i, line := range lines {
		isClient, err := c.add(line)
		if err != nil {
			t.Fatal(err)
		}
		if isClient != (i < len(lines)-1) {
			t.Errorf("%q read as the client's: %v", line, isClient)
		}
	}
	if len(c.Bets) != 2 || len(c.Pages) != 1 || len(c.Sockets) != 3 {
		t.Fatalf("read %d bets, %d pages, %d events of WebSockets; want 2, 1 and 3", len(c.Bets), len(c.Pages), len(c.Sockets))
	}
	bet := c.Bets[0]
	if bet.answer() != "accepted" || !bet.answeredByRetry() || bet.Attempts[0].Took != 2*time.Second || len(bet.keys()) != 1 {
		t.Errorf("bet = %+v, want one key, accepted by its retry after 2 s without an answer", bet)
	}
	if c.Sockets[0].Code != "1001" || c.Sockets[1].Code != "handshake_502" {
		t.Errorf("events = %+v, want a close 1001 and a refused handshake 502", c.Sockets)
	}
	for _, broken := range []string{"KIND_LOAD_BET run-bet-1:1000:accepted", "KIND_LOAD_PAGE 1000", "KIND_LOAD_WS soon open"} {
		if _, err := (&clientLog{}).add(broken); err == nil {
			t.Errorf("%q read without an error", broken)
		}
	}
}

// What the client saw is split by the phases of the fault; the tail of 503
// after the return and the bets of the fault answered by a retry are
// counted apart.
func TestViewOf(t *testing.T) {
	start := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return start.Add(time.Duration(s) * time.Second) }
	tl := timeline{FaultStart: at(60), Returned: at(180)}
	c := clientLog{
		Bets: []logicalBet{
			{Attempts: []attempt{{Key: "k1", At: at(10), Answer: "accepted"}}},
			{Attempts: []attempt{{Key: "k2", At: at(70), Answer: "status_503"}, {Key: "k2", At: at(71), Answer: "status_503"}}},
			{Attempts: []attempt{{Key: "k3", At: at(175), Answer: "status_503"}, {Key: "k3", At: at(183), Answer: "status_503"}, {Key: "k3", At: at(185), Answer: "accepted"}}},
		},
		Pages:   []pageEvent{{At: at(20), Status: "200"}, {At: at(90), Status: "200"}},
		Sockets: []socketEvent{{At: at(61), Kind: "close", Code: "1001"}, {At: at(200), Kind: "open"}},
	}
	v := viewOf(c, tl)
	if v.Bets[phaseBefore]["accepted"] != 1 || v.Bets[phaseDuring]["status_503"] != 1 || v.Bets[phaseDuring]["accepted"] != 1 {
		t.Errorf("bets by phase = %v", v.Bets)
	}
	if v.Attempts[phaseAfter]["status_503"] != 1 || v.Attempts[phaseAfter]["accepted"] != 1 || v.Attempts[phaseDuring]["status_503"] != 3 {
		t.Errorf("attempts by phase = %v", v.Attempts)
	}
	if v.Tail503S != 3 || v.AnsweredByRetry != 1 {
		t.Errorf("tail of 503 %v s, answered by a retry %d; want 3 s and 1", v.Tail503S, v.AnsweredByRetry)
	}
	if v.Sockets[phaseDuring]["close 1001"] != 1 || v.Sockets[phaseAfter]["open"] != 1 || v.Pages[phaseBefore]["200"] != 1 {
		t.Errorf("sockets %v, pages %v", v.Sockets, v.Pages)
	}
	if !strings.Contains(strings.Join(phaseOrder, ","), "during") {
		t.Error("the phases have no during")
	}
}

// A kill catches a bet whose first attempt was sent before the new pod was
// ready and had no answer before the kill: under way at the kill, or sent on
// a connection to the dead pod after it.
func TestCaughtBy(t *testing.T) {
	kill := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	back := kill.Add(10 * time.Second)
	bet := func(start, took time.Duration) logicalBet {
		return logicalBet{Attempts: []attempt{{At: kill.Add(start), Took: took}}}
	}
	for _, caught := range []logicalBet{bet(-time.Second, 5*time.Second), bet(3*time.Second, 12*time.Second)} {
		if !caughtBy(caught, kill, back) {
			t.Errorf("a bet sent at %v for %v is not caught", caught.Attempts[0].At, caught.Attempts[0].Took)
		}
	}
	for _, missed := range []logicalBet{bet(-5*time.Second, time.Second), bet(11*time.Second, 2*time.Second)} {
		if caughtBy(missed, kill, back) {
			t.Errorf("a bet answered before the kill, or sent once the pod was back, is caught: %v", missed.Attempts[0].At)
		}
	}
}
