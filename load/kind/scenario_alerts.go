package main

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// alertRule is an alert a scenario requires: its name, the job it is of,
// the severity it must have, and how soon after the fault began it must
// start firing.
type alertRule struct {
	Name     string
	Job      string
	Severity string
	Within   time.Duration
}

// alertMatch is an alert a scenario allows: by name, and by job when Job is
// set, or of any job but NotJob when that is.
type alertMatch struct {
	Name   string
	Job    string
	NotJob string
}

func (m alertMatch) matches(a firedAlert) bool {
	job := labelValue(a.Labels, "job")
	return a.Name == m.Name && (m.Job == "" || job == m.Job) && (m.NotJob == "" || job != m.NotJob)
}

// labelValue reads one label of the labels an alert is shown with.
func labelValue(labels, name string) string {
	for _, pair := range strings.Split(labels, ",") {
		if value, found := strings.CutPrefix(pair, name+"="); found {
			return value
		}
	}
	return ""
}

// requiredAlert is how a required alert came: its delay from the fault's
// start, nil when it did not come, and the severity it came with against
// the one it must have.
type requiredAlert struct {
	Name         string   `json:"name"`
	Job          string   `json:"job"`
	WantSeverity string   `json:"want_severity"`
	WithinS      float64  `json:"within_s"`
	DelayS       *float64 `json:"delay_s,omitempty"`
	Severity     string   `json:"severity,omitempty"`
}

// alertVerdict is how a scenario's alerts are judged: the required ones,
// those allowed, the critical ones that fail it, and the warnings it only
// shows; or why Alertmanager could not be read.
type alertVerdict struct {
	Required []requiredAlert `json:"required"`
	Allowed  []firedAlert    `json:"allowed,omitempty"`
	Failing  []firedAlert    `json:"failing,omitempty"`
	Warnings []firedAlert    `json:"warnings,omitempty"`
	Unread   string          `json:"unread,omitempty"`
}

// failures says what of the verdict fails the scenario. Alerts that were
// not read fail it on their own: an alert that did not come is confirmed
// only by reading them.
func (v alertVerdict) failures() []string {
	if v.Unread != "" {
		return []string{"the alerts could not be read, so neither a required alert nor the absence of a critical one is confirmed: " + v.Unread}
	}
	var failed []string
	for _, r := range v.Required {
		switch {
		case r.DelayS == nil:
			failed = append(failed, fmt.Sprintf("%s of %s did not fire", r.Name, r.Job))
		case *r.DelayS > r.WithinS:
			failed = append(failed, fmt.Sprintf("%s of %s fired %.0f s after the fault, later than %.0f s", r.Name, r.Job, *r.DelayS, r.WithinS))
		}
		if r.DelayS != nil && r.Severity != r.WantSeverity {
			failed = append(failed, fmt.Sprintf("%s of %s fired as %s, not %s", r.Name, r.Job, r.Severity, r.WantSeverity))
		}
	}
	for _, a := range v.Failing {
		failed = append(failed, fmt.Sprintf("the critical alert %s fired (%s)", a.Name, a.Labels))
	}
	return failed
}

// judgeScenarioAlerts judges the alerts that fired from the fault's start to
// the end of the run against the scenario's sets. A required alert counts
// at its first firing from the fault's start; any other critical one fails
// the run unless allowed; a warning is shown.
func judgeScenarioAlerts(s scenarioDef, alerts []firedAlert, faultStart, end time.Time) alertVerdict {
	var v alertVerdict
	required := map[int]bool{}
	for _, rule := range s.Required {
		v.Required = append(v.Required, rule.judge(alerts, faultStart, required))
	}
	for i, a := range alerts {
		if required[i] || a.LastSeen.Before(faultStart) || a.StartsAt.After(end) {
			continue
		}
		switch {
		case allowedBy(s.Allowed, a):
			v.Allowed = append(v.Allowed, a)
		case a.Severity == "critical":
			v.Failing = append(v.Failing, a)
		default:
			v.Warnings = append(v.Warnings, a)
		}
	}
	return v
}

// judge finds the required alert among those that fired from the fault's
// start and marks them in counted: one of the wanted severity counts before
// any other, then the earliest.
func (rule alertRule) judge(alerts []firedAlert, faultStart time.Time, counted map[int]bool) requiredAlert {
	r := requiredAlert{Name: rule.Name, Job: rule.Job, WantSeverity: rule.Severity, WithinS: rule.Within.Seconds()}
	for i, a := range alerts {
		if a.Name != rule.Name || labelValue(a.Labels, "job") != rule.Job || a.StartsAt.Before(faultStart) {
			continue
		}
		delay := a.StartsAt.Sub(faultStart).Seconds()
		wanted, had := a.Severity == rule.Severity, r.DelayS != nil && r.Severity == rule.Severity
		if r.DelayS == nil || wanted && !had || wanted == had && delay < *r.DelayS {
			r.DelayS, r.Severity = &delay, a.Severity
		}
		counted[i] = true
	}
	return r
}

func allowedBy(allowed []alertMatch, a firedAlert) bool {
	for _, m := range allowed {
		if m.matches(a) {
			return true
		}
	}
	return false
}

// restartFailures names the containers that restarted during the run and
// the pods made anew that are not of a workload the scenario breaks, given
// as namespace/name: a pod of one of those made anew is the fault itself. A
// container that restarted, the Strimzi operator's too, is never allowed.
func restartFailures(restarts []restart, breaks []string) []string {
	var failed []string
	for _, r := range restarts {
		switch {
		case !r.Created && r.Restarts > 0:
			failed = append(failed, fmt.Sprintf("%s restarted %d times", r.Container, r.Restarts))
		case r.Created && !slices.ContainsFunc(breaks, func(workload string) bool { return podOfWorkload(r.Container, workload) }):
			failed = append(failed, r.Container+" was made anew, though the scenario does not break it")
		}
	}
	return failed
}

// podOfWorkload tells whether a pod, as namespace/name, is one of the
// workload's: a Deployment names its pods with two hashes after its own
// name, a StatefulSet or a Strimzi pod set with an ordinal.
func podOfWorkload(pod, workload string) bool {
	rest, found := strings.CutPrefix(pod, workload+"-")
	if !found {
		return false
	}
	parts := strings.Split(rest, "-")
	if len(parts) == 1 {
		_, err := strconv.Atoi(parts[0])
		return err == nil
	}
	return len(parts) == 2
}
