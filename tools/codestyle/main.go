// Command codestyle checks the two code style rules no linter covers
// (PRA-ENG-CODE-STYLE): a test is named TestX or TestX_condition, and a
// comment cites the spec only by canon IDs, on one line of the package doc.
//
// It reads the Go files given as arguments, prints each finding as
// path:line: message and exits with 1 when there is any.
package main

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// maxTestName keeps a test name a label: what the test checks is said by
// its condition, its subtests and its failure messages.
const maxTestName = 40

var (
	testName = regexp.MustCompile(`^Test([A-Z][A-Za-z0-9]*)(_[a-z][A-Za-z0-9]*)?$`)

	// The ID kinds of specengine.toml. The canon describes the code as it is
	// now; decisions, stages and criteria record how it got there and belong
	// in the history.
	canonID  = regexp.MustCompile(`\b(?:(?:DOM|MEC|RULE|PRA)-[A-Z0-9]+(?:-[A-Z0-9]+)*|ADR-[0-9]+)\b`)
	recordID = regexp.MustCompile(`\b(?:DEC|RM|AC)-[0-9]+\b`)
)

type finding struct {
	path    string
	line    int
	message string
}

func (f finding) String() string {
	return fmt.Sprintf("%s:%d: %s", f.path, f.line, f.message)
}

func main() {
	findings, err := check(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "codestyle:", err)
		os.Exit(2)
	}
	for _, f := range findings {
		fmt.Println(f)
	}
	if len(findings) > 0 {
		os.Exit(1)
	}
}

// check reads the files at paths and returns their findings: file by file
// in the order given, each file's by line.
func check(paths []string) ([]finding, error) {
	fset := token.NewFileSet()
	files := make([]*ast.File, len(paths))
	declared := make(map[string][]string)
	for i, path := range paths {
		file, err := parser.ParseFile(fset, path, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		files[i] = file
		if !strings.HasSuffix(path, "_test.go") {
			dir := filepath.Dir(path)
			declared[dir] = append(declared[dir], topLevelNames(file)...)
		}
	}

	var findings []finding
	for i, path := range paths {
		var inFile []finding
		if strings.HasSuffix(path, "_test.go") {
			inFile = append(inFile, testNames(fset, path, files[i], declared[filepath.Dir(path)])...)
		}
		inFile = append(inFile, specIDs(fset, files[i])...)
		slices.SortStableFunc(inFile, func(a, b finding) int { return cmp.Compare(a.line, b.line) })
		findings = append(findings, inFile...)
	}
	return findings, nil
}

// topLevelNames lists what file declares at package level, methods included.
func topLevelNames(file *ast.File) []string {
	var names []string
	for _, decl := range file.Decls {
		switch decl := decl.(type) {
		case *ast.FuncDecl:
			names = append(names, decl.Name.Name)
		case *ast.GenDecl:
			for _, spec := range decl.Specs {
				switch spec := spec.(type) {
				case *ast.TypeSpec:
					names = append(names, spec.Name.Name)
				case *ast.ValueSpec:
					for _, name := range spec.Names {
						names = append(names, name.Name)
					}
				}
			}
		}
	}
	return names
}

// testNames checks the test names in file, which lies at path. Under
// internal/ and pkg/ a test is named after a unit of its package, one of
// declared; in cmd/, e2e/, load/ and tools/ it tests a whole program, and
// only the form is checked.
func testNames(fset *token.FileSet, path string, file *ast.File, declared []string) []finding {
	slashed := "/" + filepath.ToSlash(path)
	namesUnit := strings.Contains(slashed, "/internal/") || strings.Contains(slashed, "/pkg/")

	var findings []finding
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || !isTest(fn) {
			continue
		}
		name := fn.Name.Name
		match := testName.FindStringSubmatch(name)
		var problem string
		switch {
		case match == nil:
			problem = "want TestX or TestX_condition"
		case len(name) > maxTestName:
			problem = fmt.Sprintf("%d characters, at most %d", len(name), maxTestName)
		case namesUnit && !declares(declared, match[1]):
			problem = match[1] + " is not declared in the package"
		default:
			continue
		}
		findings = append(findings, finding{path, fset.Position(fn.Pos()).Line, "test " + name + ": " + problem})
	}
	return findings
}

// declares tells whether names holds unit in any case: TestPlace tests the
// unexported place.
func declares(names []string, unit string) bool {
	return slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, unit) })
}

// isTest tells a function go test runs as a test, TestMain aside.
func isTest(fn *ast.FuncDecl) bool {
	rest, ok := strings.CutPrefix(fn.Name.Name, "Test")
	if !ok || fn.Recv != nil || fn.Name.Name == "TestMain" {
		return false
	}
	first, _ := utf8.DecodeRuneInString(rest)
	return rest == "" || !unicode.IsLower(first)
}

// specIDs checks the spec IDs the comments of file cite.
func specIDs(fset *token.FileSet, file *ast.File) []finding {
	var findings []finding
	for _, group := range file.Comments {
		canonLines := make(map[int]bool)
		for _, comment := range group.List {
			at := fset.Position(comment.Slash)
			for _, id := range recordID.FindAllString(comment.Text, -1) {
				findings = append(findings, finding{at.Filename, at.Line, id + ": decisions, stages and criteria stay out of code"})
			}
			for _, id := range canonID.FindAllString(comment.Text, -1) {
				if group != file.Doc {
					findings = append(findings, finding{at.Filename, at.Line, id + ": a canon ID belongs in the package doc"})
				}
				canonLines[at.Line] = true
			}
		}
		if group == file.Doc && len(canonLines) > 1 {
			at := fset.Position(group.Pos())
			findings = append(findings, finding{at.Filename, at.Line, "the package doc cites canon IDs on more than one line"})
		}
	}
	return findings
}
