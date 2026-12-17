package main

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// The demo runs the site, which SITE=off would leave out.
func TestDemo_needsSite(t *testing.T) {
	path := soaktest.WriteBudgets(t, `{"demo": {"demo": true, "feed_rate": 10, "event_lifetime": "16m"}}`)
	if _, err := profileOf(chain.Config{BudgetsPath: path, Profile: "demo", WithoutSite: true}); err == nil || !strings.Contains(err.Error(), "SITE=off") {
		t.Errorf("profileOf = %v, want a refusal that names SITE=off", err)
	}
}

// The welcome names both sites and the back-office at the proxy's port,
// each brand's staff, root and the variable that holds their password,
// never its value.
func TestDemoWelcome(t *testing.T) {
	t.Setenv(staffPasswordVariable, "the-secret-value")
	p := profile.Profile{Demo: true, FeedRate: 10, EventLifetime: profile.Duration(16 * time.Minute)}
	lines, err := demoWelcome(chain.Config{ProxyURL: "http://127.0.0.1:8000"}, p, "load/reports/demo-x")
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
