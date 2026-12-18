// Package ledger breaks each rule of tools/codestyle on comments and tests:
// its comments cite the spec where they must not, its tests are named
// against the rules, and its TestMain lets a test leave a goroutine running.
// It lies under pkg/, where a test is named after a unit of its package.
//
// The canon is cited on two lines: MEC-LEDGER,
// RULE-APPEND-ONLY.
package ledger

// Ledger keeps the entries, as MEC-LEDGER describes.
type Ledger struct{}

// post adds an entry, as DEC-100001 decided for RM-0001, AC-01.
func (l *Ledger) post(amount int) bool { return amount > 0 }
