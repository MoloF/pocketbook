// Package obstest holds a service to the metrics it exposes: their names,
// help, units and labels are kept in the testdata of its package, so a change
// that drops or renames one fails a test. Only tests import it.
//
// Test plumbing (MEC-PACKAGES, MEC-OBSERVABILITY).
package obstest

import (
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// The flag is named for this list alone: a test binary panics when two of
// its packages define a flag of the same name.
var update = flag.Bool("update-metrics", false, "rewrite testdata/metrics.txt with the metrics the service registers")

// metricsFile is relative to the package under test: go test runs in it.
var metricsFile = filepath.Join("testdata", "metrics.txt")

// CheckMetrics compares the metrics registered with telemetry to the list in
// testdata/metrics.txt. With -update-metrics it writes the list instead: the
// way to take it again after a deliberate change.
func CheckMetrics(t *testing.T, telemetry *obs.Telemetry) {
	t.Helper()
	got := serviceMetrics(telemetry)
	if *update {
		if err := os.MkdirAll(filepath.Dir(metricsFile), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(metricsFile, []byte(strings.Join(got, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	content, err := os.ReadFile(metricsFile)
	if err != nil {
		t.Fatalf("%v: run the test with -update-metrics to write the list", err)
	}
	want := strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")
	for _, line := range want {
		if !slices.Contains(got, line) {
			t.Errorf("missing: %s", line)
		}
	}
	for _, line := range got {
		if !slices.Contains(want, line) {
			t.Errorf("not in %s: %s", metricsFile, line)
		}
	}
}

// serviceMetrics leaves out the runtime collectors' go_ and process_
// metrics: the library defines them, and which there are depends on the
// platform and the Go version. A line starts with the metric's name.
func serviceMetrics(telemetry *obs.Telemetry) []string {
	return slices.DeleteFunc(telemetry.DescribeMetrics(), func(line string) bool {
		return strings.HasPrefix(line, `Desc{fqName: "go_`) || strings.HasPrefix(line, `Desc{fqName: "process_`)
	})
}
