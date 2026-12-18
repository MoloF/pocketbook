package main

import (
	"errors"
	"io/fs"
	"slices"
	"strings"
	"testing"
)

// ledgerPackage is the package the glossaries of the tests name.
var ledgerPackage = map[string]string{
	"pkg/ledger/ledger.go": `package ledger

const Limit = 8

var ErrClosed error

type Account struct{}

type Ledger struct {
	*Account
	entries []string
}

func (l *Ledger) Post(amount int) error { return nil }

type Store interface {
	Post(amount int) error
}

func Reserve() {}

type Set[T any] struct{ items []T }

func (s *Set[T]) Add(item T) {}

type Pair[K comparable, V any] struct {
	key   K
	value V
}

func (p Pair[K, V]) Key() K { return p.key }
`,
	"pkg/ledger/ledger_test.go": "package ledger\n\nfunc fixture() {}\n",
	"pkg/ledger/ignored.go":     "//go:build ignore\n\npackage ledger\n\nfunc Ignored() {}\n",
	"pkg/ledger/_draft.go":      "package ledger\n\nfunc Draft() {}\n",
}

// glossaryTable is a heading and the header of a checked table: its rows
// start on line 5.
const glossaryTable = "## Ledger\n\n| Термин | Имя в коде | Каталог | Канон |\n| --- | --- | --- | --- |\n"

func TestCheckGlossary(t *testing.T) {
	tests := []struct {
		name     string
		glossary string
		want     []string
	}{
		{
			name: "package-level declarations",
			glossary: glossaryTable +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Холд | `Reserve` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Лимит | `Limit` | `pkg/ledger` | MEC-LEDGER |\n" +
				"|Закрыт|`ErrClosed`|`pkg/ledger`|MEC-LEDGER|\n",
		},
		{
			name: "fields and methods",
			glossary: glossaryTable +
				"| Записи | `Ledger.entries` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт записи | `Ledger.Account` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Проводка | `Ledger.Post` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Хранилище | `Store.Post` | `pkg/ledger` | MEC-LEDGER |\n",
		},
		{
			name: "generic types",
			glossary: glossaryTable +
				"| Набор | `Set` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Элементы | `Set.items` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Добавить | `Set.Add` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Ключ | `Pair.Key` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Значение | `Pair.value` | `pkg/ledger` | MEC-LEDGER |\n",
		},
		{
			name:     "an unknown name",
			glossary: glossaryTable + "| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n",
			want:     []string{"glossary.md:5: Balance is not declared in pkg/ledger"},
		},
		{
			name: "a member another type lacks",
			glossary: glossaryTable +
				"| Проводка | `Account.Post` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Записи | `Store.entries` | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{
				"glossary.md:5: Account.Post is not declared in pkg/ledger",
				"glossary.md:6: Store.entries is not declared in pkg/ledger",
			},
		},
		{
			name:     "a method without its type",
			glossary: glossaryTable + "| Проводка | `Post` | `pkg/ledger` | MEC-LEDGER |\n",
			want:     []string{"glossary.md:5: Post is not declared in pkg/ledger"},
		},
		{
			name: "files the build leaves out",
			glossary: glossaryTable +
				"| Фикстура | `fixture` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Пропуск | `Ignored` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Черновик | `Draft` | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{
				"glossary.md:5: fixture is not declared in pkg/ledger",
				"glossary.md:6: Ignored is not declared in pkg/ledger",
				"glossary.md:7: Draft is not declared in pkg/ledger",
			},
		},
		{
			name: "an unknown directory",
			glossary: glossaryTable +
				"| Журнал | `Journal` | `pkg/journal` | MEC-LEDGER |\n" +
				"| Запись | `Entry` | `pkg/journal` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | `pkg/ledger/ledger.go` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | `pkg/ledger/ledger.go/ledger` | MEC-LEDGER |\n",
			want: []string{
				"glossary.md:5: no directory pkg/journal",
				"glossary.md:6: no directory pkg/journal",
				"glossary.md:7: no directory pkg/ledger/ledger.go",
				"glossary.md:8: no directory pkg/ledger/ledger.go/ledger",
			},
		},
		{
			name: "malformed rows",
			glossary: glossaryTable +
				"| Счёт | Ledger | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | pkg/ledger | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | `pkg/ledger` |\n" +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER | ledger |\n" +
				"| Счёт | `Ledger.Post.Amount` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` `Store` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт | `ledger.Ledger()` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | `../ledger` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | `/pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | `./pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт | `Ledger` | `pkg/ledger/` | MEC-LEDGER |\n",
			want: []string{
				"glossary.md:5: " + malformedRow,
				"glossary.md:6: " + malformedRow,
				"glossary.md:7: " + malformedRow,
				"glossary.md:8: " + malformedRow,
				"glossary.md:9: " + malformedRow,
				"glossary.md:10: " + malformedRow,
				"glossary.md:11: " + malformedRow,
				"glossary.md:12: " + malformedRow,
				"glossary.md:13: " + malformedRow,
				"glossary.md:14: " + malformedRow,
				"glossary.md:15: " + malformedRow,
			},
		},
		{
			name: "rows without outer pipes",
			glossary: glossaryTable +
				"Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER\n" +
				"| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n" +
				"Остаток | `Remainder` | `pkg/ledger` | MEC-LEDGER\n" +
				"A line right under the table\n",
			want: []string{
				"glossary.md:6: Balance is not declared in pkg/ledger",
				"glossary.md:7: Remainder is not declared in pkg/ledger",
				"glossary.md:8: " + malformedRow,
			},
		},
		{
			name: "a header without outer pipes",
			glossary: "Термин | Имя в коде | Каталог | Канон\n:--- | --- | --- | ---:\n" +
				"Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER\n",
			want: []string{"glossary.md:3: Balance is not declared in pkg/ledger"},
		},
		{
			name: "escaped pipes",
			glossary: glossaryTable +
				"| Ввод \\| вывод | `Ledger` | `pkg/ledger` | MEC-LEDGER \\| MEC-OUTBOX |\n",
		},
		{
			name: "findings by line",
			glossary: glossaryTable +
				"| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n" +
				"| Счёт | Ledger | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{
				"glossary.md:5: Balance is not declared in pkg/ledger",
				"glossary.md:6: " + malformedRow,
			},
		},
		{
			name: "a table under another header",
			glossary: "| Термин | Значение |\n| --- | --- |\n" +
				"| Холд | `Hold` в `pkg/hold` |\n" +
				"| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n" +
				"\n" + glossaryTable +
				"| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{"glossary.md:10: Balance is not declared in pkg/ledger"},
		},
		{
			name: "a header with a typo",
			glossary: "| Термин | Имя в коде | Каталог | Канон (ID) |\n| --- | --- | --- | --- |\n" +
				"| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n" +
				"\n" + glossaryTable +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{"glossary.md:1: " + malformedHeader},
		},
		{
			name: "a header right under prose",
			glossary: "Пример: a | b\n| Термин | Имя в коде | Каталог | Канон |\n| --- | --- | --- | --- |\n" +
				"| Нет | `Nope` | `pkg/ledger` | MEC-LEDGER |\n" +
				"\n" + glossaryTable +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{"glossary.md:4: Nope is not declared in pkg/ledger"},
		},
		{
			name: "a header inside another table",
			glossary: "| Термин | Значение |\n| --- | --- |\n| Холд | резерв |\n" +
				"| Термин | Имя в коде | Каталог | Канон |\n" +
				"| Нет | `Nope` | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{"glossary.md:5: Nope is not declared in pkg/ledger"},
		},
		{
			name: "an unclosed code block",
			glossary: glossaryTable +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n" +
				"\n```\n" + glossaryTable +
				"| Нет | `Nope` | `pkg/ledger` | MEC-LEDGER |\n",
			want: []string{"glossary.md:7: " + unclosedFence},
		},
		{
			name: "a table in a code block",
			glossary: "```markdown\n" + glossaryTable +
				"| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n" +
				"```\n" +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n" +
				"\n" + glossaryTable +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n",
		},
		{
			name: "Windows line ends",
			glossary: strings.ReplaceAll(glossaryTable+
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n"+
				"| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |\n", "\n", "\r\n"),
			want: []string{"glossary.md:6: Balance is not declared in pkg/ledger"},
		},
		{
			name:     "no newline at the end",
			glossary: glossaryTable + "| Баланс | `Balance` | `pkg/ledger` | MEC-LEDGER |",
			want:     []string{"glossary.md:5: Balance is not declared in pkg/ledger"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			writeFiles(t, ledgerPackage)
			writeFiles(t, map[string]string{"glossary.md": tt.glossary})

			findings, err := checkGlossary("glossary.md")
			if err != nil {
				t.Fatal(err)
			}
			if got := findingLines(findings); !slices.Equal(got, tt.want) {
				t.Errorf("findings:\n%q\nwant:\n%q", got, tt.want)
			}
		})
	}
}

func TestCheckGlossary_noTable(t *testing.T) {
	const noRow = "glossary.md: no row under the header "
	tests := []struct {
		name     string
		glossary string
		want     string
	}{
		{name: "an empty file", want: noRow + headerRow},
		{
			name: "another canon column",
			glossary: "| Термин | Имя в коде | Каталог | Канон (ID) |\n| --- | --- | --- | --- |\n" +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n",
			want: noRow + headerRow + "\nglossary.md:1: " + malformedHeader,
		},
		{
			name: "a fifth column",
			glossary: "| Термин | Имя в коде | Каталог | Канон | Тест |\n| --- | --- | --- | --- | --- |\n" +
				"| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER | да |\n",
			want: noRow + headerRow + "\nglossary.md:1: " + malformedHeader,
		},
		{name: "a header without rows", glossary: glossaryTable, want: noRow + headerRow},
		{
			name:     "a table only in a code block",
			glossary: "```\n" + glossaryTable + "| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n```\n",
			want:     noRow + headerRow,
		},
		{
			name:     "a code block left open",
			glossary: "Пример:\n```\n" + glossaryTable + "| Счёт | `Ledger` | `pkg/ledger` | MEC-LEDGER |\n",
			want:     noRow + headerRow + "\nglossary.md:2: " + unclosedFence,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			writeFiles(t, ledgerPackage)
			writeFiles(t, map[string]string{"glossary.md": tt.glossary})

			_, err := checkGlossary("glossary.md")
			if err == nil || err.Error() != tt.want {
				t.Errorf("error:\n%v\nwant:\n%s", err, tt.want)
			}
		})
	}
}

func TestCheckGlossary_noFile(t *testing.T) {
	t.Chdir(t.TempDir())
	if _, err := checkGlossary("glossary.md"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("error %v, want one for a missing file", err)
	}
}
