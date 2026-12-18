package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// writeFiles writes files, contents by path, below the current directory and
// returns their paths, sorted.
func writeFiles(t *testing.T, files map[string]string) []string {
	t.Helper()
	var paths []string
	for path, content := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return paths
}

// findingLines returns findings as the command prints them, one a line.
func findingLines(findings []finding) []string {
	var lines []string
	for _, f := range findings {
		lines = append(lines, f.String())
	}
	return lines
}

// leakChecked is a TestMain file that meets the leak check, for the cases
// about the other rules.
func leakChecked(pkg string) string {
	return "package " + pkg + "\n\nimport (\n\t\"testing\"\n\n\t\"go.uber.org/goleak\"\n)\n\n" +
		"func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }\n"
}

func TestCheck(t *testing.T) {
	const ledger = "package ledger\n\ntype Ledger struct{}\n\nfunc (l *Ledger) post() {}\n"
	const noLeakCheck = ": want a TestMain that calls goleak.VerifyTestMain or standtest.Run"
	tests := []struct {
		name  string
		files map[string]string
		want  []string
	}{
		{
			name: "tests named after declared units",
			files: map[string]string{
				"pkg/ledger/ledger.go": ledger,
				"pkg/ledger/ledger_test.go": `package ledger

import (
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M)          { goleak.VerifyTestMain(m) }
func TestLedger(t *testing.T)        {}
func TestPost_negative(t *testing.T) {}
func Testable()                      {}
`,
			},
		},
		{
			name: "a unit the package lacks",
			files: map[string]string{
				"internal/wallet/ledger.go":      ledger,
				"internal/wallet/ledger_test.go": "package ledger\n\nimport \"testing\"\n\nfunc TestBalance(t *testing.T) {}\n",
				"internal/wallet/main_test.go":   leakChecked("ledger"),
			},
			want: []string{"internal/wallet/ledger_test.go:5: test TestBalance: Balance is not declared in the package"},
		},
		{
			name: "only the form outside internal and pkg",
			files: map[string]string{
				"cmd/app/app_test.go": `package main

import "testing"

func TestBalance(t *testing.T)      {}
func TestBalance_Zero(t *testing.T) {}
`,
				"cmd/app/main_test.go": leakChecked("main"),
			},
			want: []string{"cmd/app/app_test.go:6: test TestBalance_Zero: want TestX or TestX_condition"},
		},
		{
			name: "a sentence for a name",
			files: map[string]string{
				"cmd/app/app_test.go":  "package main\n\nimport \"testing\"\n\nfunc TestLedgerRejectsANegativeAmountOfMoneyAtOnce(t *testing.T) {}\n",
				"cmd/app/main_test.go": leakChecked("main"),
			},
			want: []string{"cmd/app/app_test.go:5: test TestLedgerRejectsANegativeAmountOfMoneyAtOnce: 45 characters, at most 40"},
		},
		{
			name: "canon IDs on one line of the package doc",
			files: map[string]string{
				"pkg/ledger/ledger.go": "// Package ledger moves money.\n//\n// Canon: MEC-LEDGER, RULE-APPEND-ONLY, ADR-001.\npackage ledger\n",
			},
		},
		{
			name: "canon IDs on two lines of the package doc",
			files: map[string]string{
				"pkg/ledger/ledger.go": "// Package ledger moves money: MEC-LEDGER,\n// RULE-APPEND-ONLY.\npackage ledger\n",
			},
			want: []string{"pkg/ledger/ledger.go:1: the package doc cites canon IDs on more than one line"},
		},
		{
			name: "a canon ID outside the package doc",
			files: map[string]string{
				"pkg/ledger/ledger.go": "// Package ledger moves money.\npackage ledger\n\n// Ledger follows MEC-LEDGER.\ntype Ledger struct{}\n",
			},
			want: []string{"pkg/ledger/ledger.go:4: MEC-LEDGER: a canon ID belongs in the package doc"},
		},
		{
			name: "decisions, stages and criteria",
			files: map[string]string{
				"pkg/ledger/ledger.go": "// Package ledger moves money, as DEC-100001 decided for RM-0001, AC-01.\npackage ledger\n",
			},
			want: []string{
				"pkg/ledger/ledger.go:1: DEC-100001: decisions, stages and criteria stay out of code",
				"pkg/ledger/ledger.go:1: RM-0001: decisions, stages and criteria stay out of code",
				"pkg/ledger/ledger.go:1: AC-01: decisions, stages and criteria stay out of code",
			},
		},
		{
			name: "a test package without TestMain",
			files: map[string]string{
				"cmd/app/app_test.go":  "package main\n\nimport \"testing\"\n\nfunc TestApp(t *testing.T) {}\n",
				"cmd/app/flag_test.go": "package main\n\nimport \"testing\"\n\nfunc TestFlag(t *testing.T) {}\n",
			},
			want: []string{"cmd/app/app_test.go:1: package cmd/app" + noLeakCheck},
		},
		{
			name: "a TestMain that only runs the tests",
			files: map[string]string{
				"e2e/flow_test.go": "package e2e\n\nimport \"testing\"\n\nfunc TestFlow(t *testing.T) {}\n",
				"e2e/main_test.go": `package e2e

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) { os.Exit(m.Run()) }
`,
			},
			want: []string{"e2e/main_test.go:8: package e2e" + noLeakCheck},
		},
		{
			name: "the stand in the external test package",
			files: map[string]string{
				"pkg/ledger/ledger.go":      ledger,
				"pkg/ledger/ledger_test.go": "package ledger\n\nimport \"testing\"\n\nfunc TestLedger(t *testing.T) {}\n",
				"pkg/ledger/main_test.go": `package ledger_test

import (
	"os"
	"testing"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{}, func(*standtest.Stand) {}))
}
`,
			},
		},
		{
			name: "goleak under another name",
			files: map[string]string{
				"proto/main_test.go": `package proto_test

import (
	"testing"

	leak "go.uber.org/goleak"
)

func TestMain(m *testing.M) { leak.VerifyTestMain(m) }
`,
			},
		},
		{
			name: "goleak imported, its check not called",
			files: map[string]string{
				"internal/wallet/main_test.go": `package wallet

import (
	"os"
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	_ = goleak.IgnoreCurrent()
	os.Exit(m.Run())
}
`,
			},
			want: []string{"internal/wallet/main_test.go:10: package internal/wallet" + noLeakCheck},
		},
		{
			name: "a soak program package without TestMain",
			files: map[string]string{
				"load/soak/verdict/judge_test.go": "package verdict\n\nimport \"testing\"\n\nfunc TestJudge(t *testing.T) {}\n",
			},
			want: []string{"load/soak/verdict/judge_test.go:1: package load/soak/verdict" + noLeakCheck},
		},
		{
			name: "tests of the build's tools",
			files: map[string]string{
				"tools/app/app_test.go": "package main\n\nimport \"testing\"\n\nfunc TestApp(t *testing.T) {}\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			findings, err := check(writeFiles(t, tt.files))
			if err != nil {
				t.Fatal(err)
			}
			if got := findingLines(findings); !slices.Equal(got, tt.want) {
				t.Errorf("findings:\n%q\nwant:\n%q", got, tt.want)
			}
		})
	}
}
