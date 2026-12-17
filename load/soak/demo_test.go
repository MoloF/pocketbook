package main

import (
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The demo of `make demo` ships with the other profiles: no load, no
// length, no budgets, a feed a person can follow.
func TestTheShippedDemo(t *testing.T) {
	p, err := loadProfile("../healthz.budgets.json", "demo")
	if err != nil {
		t.Fatal(err)
	}
	if !p.Demo || p.FeedRate == 0 {
		t.Errorf("demo = %t, feed_rate = %d: want a demo with a feed", p.Demo, p.FeedRate)
	}
	if live := demoLive(p); live < demoLiveMin || live > demoLiveMax {
		t.Errorf("a match is live %s, want %s to %s", live, demoLiveMin, demoLiveMax)
	}
}

func TestADemoIsValidated(t *testing.T) {
	const demo = `"demo": true, "feed_rate": 10, "event_lifetime": "16m"`
	for _, tt := range []struct {
		name, file, wantErr string
	}{
		{name: "the demo", file: `{"demo": {` + demo + `}}`},
		{name: "a load", file: `{"demo": {` + demo + `, "rate": 20}}`, wantErr: "a demo loads nothing"},
		{name: "bets", file: `{"demo": {` + demo + `, "bet_rate": 1}}`, wantErr: "a demo loads nothing"},
		{name: "pages of the site", file: `{"demo": {` + demo + `, "site_rate": 5}}`, wantErr: "a demo loads nothing"},
		{name: "the end-to-end tests", file: `{"demo": {` + demo + `, "e2e": true}}`, wantErr: "a demo loads nothing"},
		{name: "a length", file: `{"demo": {` + demo + `, "duration": "5m"}}`, wantErr: "runs until it is interrupted"},
		{name: "a budget", file: `{"demo": {` + demo + `, "budgets": {"errors": 0}}}`, wantErr: "budget errors is set"},
		{name: "no feed", file: `{"demo": {"demo": true, "event_lifetime": "16m"}}`, wantErr: "feed_rate is 0"},
		{name: "a flood of odds", file: `{"demo": {"demo": true, "feed_rate": 100, "event_lifetime": "16m"}}`, wantErr: "feed_rate is 100"},
		// Live three quarters of the lifetime: 4m30s, then 15m45s.
		{name: "a match too short to bet on", file: `{"demo": {"demo": true, "feed_rate": 10, "event_lifetime": "6m"}}`, wantErr: "live 4m30s"},
		{name: "a match too long to wait for", file: `{"demo": {"demo": true, "feed_rate": 10, "event_lifetime": "21m"}}`, wantErr: "live 15m45s"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadProfile(writeBudgets(t, tt.file), "demo")
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("loadProfile: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("loadProfile error = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

// The demo runs the site, which SITE=off would leave out.
func TestADemoNeedsTheSite(t *testing.T) {
	path := writeBudgets(t, `{"demo": {"demo": true, "feed_rate": 10, "event_lifetime": "16m"}}`)
	if _, err := profileOf(config{BudgetsPath: path, Profile: "demo", WithoutSite: true}); err == nil || !strings.Contains(err.Error(), "SITE=off") {
		t.Errorf("profileOf = %v, want a refusal that names SITE=off", err)
	}
}

// The welcome names both sites and the back-office at the proxy's port,
// each brand's staff, root and the variable that holds their password,
// never its value.
func TestTheDemoSaysWhereEverythingIs(t *testing.T) {
	t.Setenv(staffPasswordVariable, "the-secret-value")
	p := profile{Demo: true, FeedRate: 10, EventLifetime: duration(16 * time.Minute)}
	lines, err := demoWelcome(config{ProxyURL: "http://127.0.0.1:8000"}, p, "load/reports/demo-x")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Join(lines, "\n")
	for _, want := range []string{
		"http://brand-a.localhost:8000", "http://brand-b.localhost:8000", "http://bo.localhost:8000",
		"support-a, finance-a, admin-a", "support-b, finance-b, admin-b", "staff of every brand: root", staffPasswordVariable,
		"«Зарегистрироваться»", "«Пополнить»", "4m0s before it starts and is live 12m0s", "load/reports/demo-x-*.log",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the welcome has no %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "the-secret-value") {
		t.Error("the welcome prints the staff's password")
	}
}

// The line watch keeps every message of a run until it ends: a demo, which
// runs until it is stopped, starts none, and every measured run does.
func TestOnlyAMeasuredRunWatchesTheLine(t *testing.T) {
	for _, name := range []string{"smoke", "soak", "e2e", "demo"} {
		t.Run(name, func(t *testing.T) {
			p, err := loadProfile("../healthz.budgets.json", name)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := p.watchesTheLine(), name != "demo"; got != want {
				t.Errorf("watches the line: %t, want %t", got, want)
			}
		})
	}
}

// With ownGroups, as the demo runs, a child has a process group of its own,
// so a Ctrl+C at the terminal reaches the harness alone; otherwise it shares
// the harness's group.
func TestTheDemoStartsChildrenInTheirOwnGroups(t *testing.T) {
	for _, tt := range []struct {
		name string
		own  bool
	}{{"the demo", true}, {"a measured run", false}} {
		t.Run(tt.name, func(t *testing.T) {
			was := ownGroups
			ownGroups = tt.own
			t.Cleanup(func() { ownGroups = was })
			c, err := startChild(filepath.Join(t.TempDir(), "sleep.log"), time.Second, nil, "/bin/sleep", "30")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(c.halt)
			group, err := syscall.Getpgid(c.cmd.Process.Pid)
			if err != nil {
				t.Fatal(err)
			}
			if apart := group != syscall.Getpgrp(); apart != tt.own {
				t.Errorf("the child's group %d apart from the harness's %d: %t, want %t", group, syscall.Getpgrp(), apart, tt.own)
			}
		})
	}
}
