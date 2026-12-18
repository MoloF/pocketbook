// Command codestyle checks the code style rules no linter covers
// (PRA-ENG-CODE-STYLE, PRA-ENG-STABILITY, MEC-GLOSSARY): a test is named
// TestX or TestX_condition, a comment cites the spec only by canon IDs, on
// one line of the package doc, a test package fails when a test leaves a
// goroutine running, a package under internal/ exports no bare UUID, and a
// Go name the spec glossary gives is declared where it says.
//
// It reads the Go files given as arguments and, with -glossary, a glossary
// of the spec, prints each finding as path:line: message and exits with 1
// when there is any.
package main

import (
	"cmp"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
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

	// leakRoots hold the code whose tests must fail on a goroutine left
	// running: the services, the shared packages, the end-to-end tests, the
	// contracts and the soak program. tools/ holds the build's own helpers
	// and stays outside.
	leakRoots = []string{"cmd", "internal", "pkg", "e2e", "proto", "load"}

	// leakChecks are the calls that fail a test binary on a goroutine its
	// tests left running, by import path: goleak's own, and standtest's for
	// a package that needs the stand, which ends with goleak's check.
	leakChecks = map[string]string{
		"go.uber.org/goleak":                        "VerifyTestMain",
		"github.com/MoloF/pocketbook/pkg/standtest": "Run",
	}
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
	glossary := flag.String("glossary", "", "a spec glossary whose Go names must be declared in the directories its rows name, relative to the current one")
	flag.Parse()
	findings, err := run(*glossary, flag.Args())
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

// run checks the Go files at paths and, when glossary names one, a glossary
// of the spec.
func run(glossary string, paths []string) ([]finding, error) {
	findings, err := check(paths)
	if err != nil || glossary == "" {
		return findings, err
	}
	inGlossary, err := checkGlossary(glossary)
	return append(findings, inGlossary...), err
}

// check reads the files at paths and returns their findings: file by file
// in the order given, each file's by line. A package is judged by the files
// of its directory among paths.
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

	leaks := unverifiedLeaks(fset, paths, files)
	var findings []finding
	for i, path := range paths {
		var inFile []finding
		if strings.HasSuffix(path, "_test.go") {
			inFile = append(inFile, testNames(fset, path, files[i], declared[filepath.Dir(path)])...)
		}
		if leak, ok := leaks[path]; ok {
			inFile = append(inFile, leak)
		}
		inFile = append(inFile, specIDs(fset, files[i])...)
		inFile = append(inFile, bareUUIDs(fset, path, files[i])...)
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
	namesUnit := under(path, "internal", "pkg")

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

// under tells whether path lies below a directory named one of roots, at
// any depth: the fixtures in testdata/ copy the repository's layout.
func under(path string, roots ...string) bool {
	slashed := "/" + filepath.ToSlash(path)
	return slices.ContainsFunc(roots, func(root string) bool { return strings.Contains(slashed, "/"+root+"/") })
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

// unverifiedLeaks returns, by the file it points at, a finding for each
// package under leakRoots whose tests would pass with a goroutine left
// running: none of the test files of its directory, the external test
// package's included, has a TestMain that calls one of leakChecks. The
// finding points at the TestMain there is, else at the package clause of
// the package's first test file.
func unverifiedLeaks(fset *token.FileSet, paths []string, files []*ast.File) map[string]finding {
	type testPackage struct {
		path     string // where a finding points
		line     int
		verified bool
	}
	packages := make(map[string]*testPackage)
	for i, path := range paths {
		if !strings.HasSuffix(path, "_test.go") || !under(path, leakRoots...) {
			continue
		}
		dir := filepath.Dir(path)
		pkg, ok := packages[dir]
		if !ok {
			pkg = &testPackage{path: path, line: fset.Position(files[i].Package).Line}
			packages[dir] = pkg
		}
		if decl := testMain(files[i]); decl != nil {
			pkg.path, pkg.line = path, fset.Position(decl.Pos()).Line
			pkg.verified = pkg.verified || callsLeakCheck(files[i], decl)
		}
	}

	leaks := make(map[string]finding)
	for dir, pkg := range packages {
		if !pkg.verified {
			message := "package " + filepath.ToSlash(dir) + ": want a TestMain that calls goleak.VerifyTestMain or standtest.Run"
			leaks[pkg.path] = finding{pkg.path, pkg.line, message}
		}
	}
	return leaks
}

// testMain returns the TestMain file declares, or nil.
func testMain(file *ast.File) *ast.FuncDecl {
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == "TestMain" {
			return fn
		}
	}
	return nil
}

// callsLeakCheck tells whether decl, a TestMain of file, calls one of
// leakChecks under the name file imports its package as.
func callsLeakCheck(file *ast.File, decl *ast.FuncDecl) bool {
	checks := make(map[string]bool)
	for _, spec := range file.Imports {
		// The parser has already refused a path that does not unquote.
		importPath, _ := strconv.Unquote(spec.Path.Value)
		fn, ok := leakChecks[importPath]
		if !ok {
			continue
		}
		// Both packages are named after the last element of their path.
		name := importPath[strings.LastIndex(importPath, "/")+1:]
		if spec.Name != nil {
			name = spec.Name.Name
		}
		checks[name+"."+fn] = true
	}

	called := false
	ast.Inspect(decl.Body, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && checks[callee(call)] {
			called = true
		}
		return !called
	})
	return called
}

// callee names the function a call calls as pkg.Func, and is empty for any
// other call.
func callee(call *ast.CallExpr) string {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return pkg.Name + "." + sel.Sel.Name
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
