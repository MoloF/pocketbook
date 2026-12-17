// Command soak is the harness behind `make load`: it runs the system under
// a profile's load and judges the run against the profile's budgets.
//
// A run goes through five steps, each a package: chain starts the services
// and checks the stand, load drives them (k6, bets and players through BFF,
// realtime clients, the site's pages), measure samples every process and
// turns the samples into the outcome, verdict judges the outcome against
// the budgets, and report writes it. This package runs the steps in order
// and stops whatever it started, on an interrupt too; it also runs the
// demo, the whole system for a person to try.
//
// The exit code is 0 when the run held every budget and 1 otherwise: a
// budget was exceeded, an event was lost, a service crashed or hung, or
// there was nothing to judge.
//
// The run's rules: PRA-STAB-SOAK, PRA-ENG-SOAK-SCENARIO.
package main
