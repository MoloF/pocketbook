// Package verdict judges what a soak run measured against the budgets of its
// profile. It owns the checks, their names, units and order, and says whether
// they all passed; it measures nothing and writes nothing.
//
// Step 4 of a soak run (PRA-STAB-SOAK, PRA-ENG-SOAK-BUDGETS).
package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// Judge sets every budget of the profile against the outcome of the run.
// Budgets the profile does not set are not checked.
func Judge(b profile.Budgets, o measure.Outcome) []Check {
	var l checklist
	l.service(b, o)
	l.bets(b, o.Bets)
	l.bff(b, o.BFF)
	l.site(b, o.Site)
	l.realtime(b, o.Realtime)
	l.settlement(b, o.Settlement)
	l.player(b, o)
	l.canary(b, o.Canary)
	l.chain(b, o.Chain)
	l.pgBouncer(b, o.PgBouncer)
	return l.checks
}

// AllPass reports whether no budget is exceeded.
func AllPass(checks []Check) bool {
	for _, c := range checks {
		if !c.Pass {
			return false
		}
	}
	return true
}

// ProbeNotes are what the probes of realtime-service gave in a run that does
// not judge them: the failures they would have added, or that they all got
// their closes.
func ProbeNotes(withProbes, without []string) []string {
	if len(withProbes) == len(without) {
		return []string{"realtime-service: the probes got their closes, a slow client 1013 and an unknown command 1008"}
	}
	return withProbes[len(without):]
}
