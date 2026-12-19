package standtest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// The alerts and the dashboards of the kind stand are files of the
// repository. These tests hold every alert to its runbook, its severity and
// a dashboard that exists, and to its tests, without a cluster.

const (
	alertRulesFile  = "../../infra/alerts/rules.yaml"
	alertTestsFile  = "../../infra/alerts/rules.test.yaml"
	runbooksDir     = "../../runbooks"
	dashboardsDir   = "../../infra/dashboards"
	datasourcesFile = "../../deploy/compose/grafana/datasources.yaml"

	// runbookURL is where an alert's runbook is read from: the file
	// runbooks/<alert>.md on the main branch.
	runbookURL = "https://github.com/MoloF/pocketbook/blob/main/runbooks/"

	// dashboardCount is the number of dashboards of the stand.
	dashboardCount = 5
)

// Alertmanager routes these; an alert of another severity reaches no one.
var severities = []string{"critical", "warning"}

type alertRule struct {
	Alert       string            `yaml:"alert"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

func readAlertRules(t *testing.T) []alertRule {
	t.Helper()
	var file struct {
		Groups []struct {
			Rules []alertRule `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, alertRulesFile)), &file); err != nil {
		t.Fatalf("%s: %v", alertRulesFile, err)
	}
	var rules []alertRule
	for _, group := range file.Groups {
		rules = append(rules, group.Rules...)
	}
	if len(rules) == 0 {
		t.Fatalf("%s holds no rule", alertRulesFile)
	}
	return rules
}

// dashboard is what the tests read of a dashboard of Grafana: its UID, its
// title and the data source of every panel and query.
type dashboard struct {
	UID    string `json:"uid"`
	Title  string `json:"title"`
	Panels []struct {
		Title      string     `json:"title"`
		Datasource datasource `json:"datasource"`
		Targets    []struct {
			Datasource datasource `json:"datasource"`
		} `json:"targets"`
	} `json:"panels"`
}

type datasource struct {
	UID string `json:"uid"`
}

// readDashboards returns the dashboards by the name of their file.
func readDashboards(t *testing.T) map[string]dashboard {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dashboardsDir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	dashboards := map[string]dashboard{}
	for _, path := range paths {
		var d dashboard
		if err := json.Unmarshal([]byte(readFile(t, path)), &d); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		dashboards[filepath.Base(path)] = d
	}
	return dashboards
}

// Every alert has a severity Alertmanager routes, a summary, the runbook
// named after it, and the UID of one of the dashboards; every runbook is an
// alert's.
func TestStand_kindAlertAnnotations(t *testing.T) {
	var uids []string
	for _, d := range readDashboards(t) {
		uids = append(uids, d.UID)
	}
	alerts := map[string]bool{"README": true}
	for _, rule := range readAlertRules(t) {
		if rule.Alert == "" {
			t.Errorf("%s holds a rule that is not an alert", alertRulesFile)
			continue
		}
		alerts[rule.Alert] = true
		if !slices.Contains(severities, rule.Labels["severity"]) {
			t.Errorf("%s: severity %q, want one of %v", rule.Alert, rule.Labels["severity"], severities)
		}
		if rule.Annotations["summary"] == "" {
			t.Errorf("%s has no summary", rule.Alert)
		}
		if url := rule.Annotations["runbook_url"]; url != runbookURL+rule.Alert+".md" {
			t.Errorf("%s: runbook_url %q, want %s%s.md", rule.Alert, url, runbookURL, rule.Alert)
		}
		if _, err := os.Stat(filepath.Join(runbooksDir, rule.Alert+".md")); err != nil {
			t.Errorf("%s has no runbook: %v", rule.Alert, err)
		}
		if uid := rule.Annotations["dashboard"]; !slices.Contains(uids, uid) {
			t.Errorf("%s: dashboard %q, want the UID of one of %v", rule.Alert, uid, uids)
		}
	}
	runbooks, err := filepath.Glob(filepath.Join(runbooksDir, "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range runbooks {
		if name := strings.TrimSuffix(filepath.Base(path), ".md"); !alerts[name] {
			t.Errorf("%s is the runbook of no alert", path)
		}
	}
}

// The tests of the rules make every alert fire somewhere and keep silent
// somewhere else.
func TestStand_kindAlertTests(t *testing.T) {
	var file struct {
		Tests []struct {
			Cases []struct {
				Alertname string `yaml:"alertname"`
				ExpAlerts []any  `yaml:"exp_alerts"`
			} `yaml:"alert_rule_test"`
		} `yaml:"tests"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, alertTestsFile)), &file); err != nil {
		t.Fatalf("%s: %v", alertTestsFile, err)
	}
	firing, silent := map[string]bool{}, map[string]bool{}
	for _, test := range file.Tests {
		for _, c := range test.Cases {
			if len(c.ExpAlerts) > 0 {
				firing[c.Alertname] = true
			} else {
				silent[c.Alertname] = true
			}
		}
	}
	for _, rule := range readAlertRules(t) {
		if !firing[rule.Alert] {
			t.Errorf("%s: no test of %s makes it fire", rule.Alert, alertTestsFile)
		}
		if !silent[rule.Alert] {
			t.Errorf("%s: no test of %s wants it silent", rule.Alert, alertTestsFile)
		}
	}
}

// The stand has five dashboards, each with a UID of its own and a title,
// and every panel reads a data source Grafana is given.
func TestStand_kindDashboards(t *testing.T) {
	var sources struct {
		Datasources []datasource `yaml:"datasources"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, datasourcesFile)), &sources); err != nil {
		t.Fatalf("%s: %v", datasourcesFile, err)
	}
	known := map[string]bool{}
	for _, source := range sources.Datasources {
		known[source.UID] = true
	}

	dashboards := readDashboards(t)
	if len(dashboards) != dashboardCount {
		t.Errorf("%s holds %d dashboards, want %d", dashboardsDir, len(dashboards), dashboardCount)
	}
	owners := map[string]string{}
	for file, d := range dashboards {
		if d.UID == "" || d.Title == "" {
			t.Errorf("%s: UID %q, title %q; want both", file, d.UID, d.Title)
		}
		if other, taken := owners[d.UID]; taken {
			t.Errorf("%s and %s share the UID %q", other, file, d.UID)
		}
		owners[d.UID] = file
		for _, panel := range d.Panels {
			used := []datasource{panel.Datasource}
			for _, target := range panel.Targets {
				used = append(used, target.Datasource)
			}
			for _, source := range used {
				if source.UID != "" && !known[source.UID] {
					t.Errorf("%s, panel %q: data source %q, which %s does not give", file, panel.Title, source.UID, datasourcesFile)
				}
			}
		}
	}
}
