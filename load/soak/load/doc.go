// Package load places the bets of a soak run and measures what they came to.
//
// It owns the bet scenario, the players' traffic through BFF, a run's brand
// and users in Keycloak, the voids and the settlements by hand, the
// realtime-service clients and probes, and k6's command lines. Every
// request goes through BFF with a token of the run, and the harness writes
// no event of its own: it reads the event topics and the bet tables to check
// them. It scrapes no service and judges no budget.
//
// Step 2 of a soak run (PRA-ENG-SOAK-SCENARIO, MEC-BET-PLACEMENT).
package load
