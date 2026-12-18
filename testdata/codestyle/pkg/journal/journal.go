// Package journal keeps the rules ledger breaks, so tools/codestyle finds
// nothing in it. Its TestMain sits in the external test package and still
// checks the package's tests for goroutines left running.
package journal

// Journal keeps the entries.
type Journal struct {
	entries []string
}
