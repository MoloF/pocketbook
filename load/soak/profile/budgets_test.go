package profile

import "testing"

// Named lists the groups one after another, and a profile is refused by the
// group a budget is in, so every group must hold budgets the file knows and
// the groups together must hold them all.
func TestBudgets_groups(t *testing.T) {
	all := map[string]bool{}
	for _, budget := range (Budgets{}).Named() {
		all[budget.Name] = true
	}
	tests := []struct {
		name  string
		of    []NamedBudget
		count int
	}{
		{name: "the service", of: (Budgets{}).ofService(), count: 21},
		{name: "the bets", of: (Budgets{}).ofBets(), count: 20},
		{name: "PgBouncer", of: (Budgets{}).ofPgBouncer(), count: 2},
		{name: "the chain", of: (Budgets{}).ofChain(), count: 23},
		{name: "realtime-service", of: (Budgets{}).ofRealtime(), count: 17},
		{name: "the settlement", of: (Budgets{}).ofSettlement(), count: 12},
		{name: "player-service and the canary", of: (Budgets{}).ofPlayer(), count: 16},
		{name: "the site", of: (Budgets{}).ofSite(), count: 11},
	}
	grouped := 0
	for _, tt := range tests {
		grouped += len(tt.of)
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.of) != tt.count {
				t.Errorf("%d budgets of %s, want %d", len(tt.of), tt.name, tt.count)
			}
			for _, budget := range tt.of {
				if !all[budget.Name] {
					t.Errorf("the budget %s of %s is in no profile", budget.Name, tt.name)
				}
			}
		})
	}
	if grouped != len(all) {
		t.Errorf("the groups hold %d budgets, the file %d", grouped, len(all))
	}
}
