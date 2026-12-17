package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestCheck(t *testing.T) {
	const ledger = "package ledger\n\ntype Ledger struct{}\n\nfunc (l *Ledger) post() {}\n"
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

import "testing"

func TestMain(m *testing.M)          {}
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
			},
			want: []string{"internal/wallet/ledger_test.go:5: test TestBalance: Balance is not declared in the package"},
		},
		{
			name: "only the form outside internal and pkg",
			files: map[string]string{
				"cmd/app/main_test.go": `package main

import "testing"

func TestBalance(t *testing.T)      {}
func TestBalance_Zero(t *testing.T) {}
`,
			},
			want: []string{"cmd/app/main_test.go:6: test TestBalance_Zero: want TestX or TestX_condition"},
		},
		{
			name: "a sentence for a name",
			files: map[string]string{
				"cmd/app/main_test.go": "package main\n\nimport \"testing\"\n\nfunc TestLedgerRejectsANegativeAmountOfMoneyAtOnce(t *testing.T) {}\n",
			},
			want: []string{"cmd/app/main_test.go:5: test TestLedgerRejectsANegativeAmountOfMoneyAtOnce: 45 characters, at most 40"},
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
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			var paths []string
			for path, content := range tt.files {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
				paths = append(paths, path)
			}
			slices.Sort(paths)

			findings, err := check(paths)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, f := range findings {
				got = append(got, f.String())
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("findings:\n%q\nwant:\n%q", got, tt.want)
			}
		})
	}
}
