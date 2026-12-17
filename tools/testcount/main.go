// Command testcount reads what `go test -json` writes and prints what a plain
// `go test` would: a line for each package, and the output of a package or a
// test that failed. It exits with 1 when a package or a test failed or never
// finished, or when fewer tests and subtests passed than -min.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
)

// event is the part of a test2json event this command reads.
type event struct {
	Action  string
	Package string
	Test    string
	Output  string
}

func main() {
	minPassed := flag.Int("min", 0, "the fewest tests and subtests that may pass")
	flag.Parse()
	passed, failed, err := report(os.Stdin, os.Stdout)
	switch {
	case err != nil:
		fmt.Fprintln(os.Stderr, "testcount:", err)
		os.Exit(2)
	case failed:
		os.Exit(1)
	case passed < *minPassed:
		fmt.Printf("testcount: %d tests and subtests passed, fewer than %d\n", passed, *minPassed)
		os.Exit(1)
	}
	fmt.Printf("testcount: %d tests and subtests passed, at least %d\n", passed, *minPassed)
}

// report writes the events read from r to w as plain `go test` output and
// counts the tests and subtests that passed.
func report(r io.Reader, w io.Writer) (passed int, failed bool, err error) {
	rep := &reporter{
		w:         w,
		running:   make(map[string]bool),
		byPackage: make(map[string][]string),
		byTest:    make(map[string][]string),
	}
	decoder := json.NewDecoder(r)
	for {
		var e event
		err := decoder.Decode(&e)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			rep.flush()
			return rep.passed, rep.failed, err
		}
		rep.handle(e)
	}
	rep.flush()
	return rep.passed, rep.failed, rep.err
}

// reporter holds the output of each package and each top-level test until
// it ends, and writes it only if it failed: a package that passed leaves
// its "ok" line.
type reporter struct {
	w         io.Writer
	running   map[string]bool
	byPackage map[string][]string
	byTest    map[string][]string
	passed    int
	failed    bool
	err       error
}

// write writes to w and keeps the first error: the output is what a run is
// read for, so a run that could not write it fails.
func (r *reporter) write(lines ...string) {
	for _, line := range lines {
		if r.err == nil {
			_, r.err = io.WriteString(r.w, line)
		}
	}
}

func (r *reporter) handle(e event) {
	switch e.Action {
	case "start":
		r.running[e.Package] = true
	case "build-output":
		r.write(e.Output)
	case "output":
		if e.Test == "" {
			r.byPackage[e.Package] = append(r.byPackage[e.Package], e.Output)
		} else {
			r.byTest[testKey(e)] = append(r.byTest[testKey(e)], e.Output)
		}
	case "pass", "skip", "fail":
		r.end(e)
	}
}

// end closes a package, a test or a subtest.
func (r *reporter) end(e event) {
	r.failed = r.failed || e.Action == "fail"
	if e.Test != "" && e.Action == "pass" {
		r.passed++
	}
	switch {
	case e.Test == "":
		for _, line := range r.byPackage[e.Package] {
			if e.Action != "pass" || strings.HasPrefix(line, "ok ") {
				r.write(line)
			}
		}
		delete(r.byPackage, e.Package)
		delete(r.running, e.Package)
	case !strings.Contains(e.Test, "/"):
		if e.Action == "fail" {
			r.byPackage[e.Package] = append(r.byPackage[e.Package], r.byTest[testKey(e)]...)
		}
		delete(r.byTest, testKey(e))
	}
}

// flush writes the output that never ended, all there is to tell why a run
// was cut short, and fails the run on a package that never finished.
func (r *reporter) flush() {
	for _, key := range slices.Sorted(maps.Keys(r.byTest)) {
		r.write(r.byTest[key]...)
	}
	for _, pkg := range slices.Sorted(maps.Keys(r.byPackage)) {
		r.write(r.byPackage[pkg]...)
	}
	for _, pkg := range slices.Sorted(maps.Keys(r.running)) {
		r.write("testcount: " + pkg + " never finished\n")
		r.failed = true
	}
}

// testKey names the top-level test an event belongs to: a subtest's output
// is held with its parent's.
func testKey(e event) string {
	topLevel, _, _ := strings.Cut(e.Test, "/")
	return e.Package + " " + topLevel
}
