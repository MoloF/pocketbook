package main

import (
	"cmp"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
)

// glossaryHeader is the header of a table whose Go names are checked. The
// spec is written in Russian, so the header is too; a table under any other
// header is prose for the reader.
var glossaryHeader = []string{"Термин", "Имя в коде", "Каталог", "Канон"}

// headerRow writes glossaryHeader as the glossary does.
var headerRow = "| " + strings.Join(glossaryHeader, " | ") + " |"

// Messages for a malformed row or header, and for a code block left open.
var (
	malformedRow    = "malformed row: want | term | `Name` or `Type.Member` | `directory` | canon |"
	malformedHeader = "a table that names «Имя в коде» wants the header " + headerRow
	unclosedFence   = "code block not closed: no line below it is checked"
)

// errNoDirectory stands for a row's directory that is missing, is a file or
// lies below one.
var errNoDirectory = errors.New("no directory")

var (
	// delimiterCell is a cell of the row that separates a table's header
	// from its body.
	delimiterCell = regexp.MustCompile(`^:?-+:?$`)
	// codeSpan is a cell that holds one span of code and nothing else.
	codeSpan = regexp.MustCompile("^`([^`]+)`$")
	// codeName is a Go name as a glossary row gives it: Name or Type.Member.
	codeName = regexp.MustCompile(`^[\p{L}_][\p{L}\p{Nd}_]*(\.[\p{L}_][\p{L}\p{Nd}_]*)?$`)
)

// glossaryRow is a row of a checked table: a Go name and the directory,
// relative to the repository root, whose package declares it.
type glossaryRow struct {
	line int
	name string
	dir  string
}

// checkGlossary reads the glossary at path and returns, in line order, a
// finding for each malformed row or header of its tables and for each row
// that names a missing directory or a name the package there does not
// declare.
func checkGlossary(path string) ([]finding, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows, findings, err := readGlossary(path, string(content))
	if err != nil {
		return nil, err
	}

	declared := make(map[string]map[string]bool) // by directory
	for _, row := range rows {
		names, ok := declared[row.dir]
		if !ok {
			names, err = packageNames(row.dir)
			if errors.Is(err, errNoDirectory) {
				findings = append(findings, finding{path, row.line, "no directory " + row.dir})
				continue
			}
			if err != nil {
				return nil, err
			}
			declared[row.dir] = names
		}
		if !names[row.name] {
			findings = append(findings, finding{path, row.line, row.name + " is not declared in " + row.dir})
		}
	}
	slices.SortStableFunc(findings, func(a, b finding) int { return cmp.Compare(a.line, b.line) })
	return findings, nil
}

// readGlossary returns the rows of the checked tables in content, which was
// read from path, and a finding for each malformed row or header. It fails
// when no checked table has a row: a header with a typo or the wrong file
// would otherwise pass with nothing checked.
func readGlossary(path, content string) ([]glossaryRow, []finding, error) {
	r := glossaryReader{path: path}
	for i, line := range strings.Split(content, "\n") {
		r.read(i+1, strings.TrimSpace(line))
	}
	if r.fenceLine > 0 {
		r.findings = append(r.findings, finding{path, r.fenceLine, unclosedFence})
	}
	if r.checkedRows == 0 {
		return nil, nil, noRows(path, r.findings)
	}
	return r.rows, r.findings, nil
}

// noRows is the error for a glossary without a checked row. It names the
// lines found so far, a header with a typo or an open code block, which
// tell why.
func noRows(path string, findings []finding) error {
	errs := []error{fmt.Errorf("%s: no row under the header %s", path, headerRow)}
	for _, f := range findings {
		errs = append(errs, errors.New(f.String()))
	}
	return errors.Join(errs...)
}

// glossaryReader reads a glossary line by line. A table ends only at a blank
// line, a heading or a code fence: the outer pipes of a row are optional, so
// a row without them still belongs to the table above it.
type glossaryReader struct {
	path        string
	rows        []glossaryRow
	findings    []finding
	checkedRows int // malformed ones included
	fenceLine   int // where the open code block starts, 0 outside one
	inTable     bool
	checked     bool
}

func (r *glossaryReader) read(line int, text string) {
	switch {
	case strings.HasPrefix(text, "```") || strings.HasPrefix(text, "~~~"):
		r.toggleFence(line)
	case r.fenceLine > 0:
		// An example in a code block, not a table.
	case text == "" || strings.HasPrefix(text, "#"):
		r.inTable = false
	case slices.Equal(tableCells(text), glossaryHeader):
		// The header opens a checked table wherever it stands: prose or
		// another table right above it must not swallow its rows.
		r.inTable, r.checked = true, true
	case !r.inTable:
		r.startTable(line, text)
	case r.checked && !isDelimiter(text):
		r.addRow(line, text)
	}
}

func (r *glossaryReader) toggleFence(line int) {
	r.inTable = false
	if r.fenceLine > 0 {
		r.fenceLine = 0
		return
	}
	r.fenceLine = line
}

// startTable reads the first line of a block that is not a checked header.
// A table that names the code column under another header is a typo that
// would leave its rows unchecked.
func (r *glossaryReader) startTable(line int, text string) {
	if !strings.Contains(text, "|") {
		return
	}
	r.inTable, r.checked = true, false
	if strings.Contains(text, glossaryHeader[1]) {
		r.findings = append(r.findings, finding{r.path, line, malformedHeader})
	}
}

func (r *glossaryReader) addRow(line int, text string) {
	r.checkedRows++
	row, ok := parseRow(line, text)
	if !ok {
		r.findings = append(r.findings, finding{r.path, line, malformedRow})
		return
	}
	r.rows = append(r.rows, row)
}

func isDelimiter(text string) bool {
	for _, cell := range tableCells(text) {
		if !delimiterCell.MatchString(cell) {
			return false
		}
	}
	return true
}

// parseRow reads a row of a checked table. Its directory must be local and
// clean, so that each directory has one spelling and stays in the
// repository.
func parseRow(line int, text string) (glossaryRow, bool) {
	cells := tableCells(text)
	if len(cells) != len(glossaryHeader) {
		return glossaryRow{}, false
	}
	name := codeSpan.FindStringSubmatch(cells[1])
	dir := codeSpan.FindStringSubmatch(cells[2])
	if name == nil || dir == nil || !codeName.MatchString(name[1]) {
		return glossaryRow{}, false
	}
	if !filepath.IsLocal(dir[1]) || filepath.Clean(dir[1]) != dir[1] {
		return glossaryRow{}, false
	}
	return glossaryRow{line: line, name: name[1], dir: dir[1]}, true
}

// tableCells splits a row, already trimmed, at the pipes Markdown reads as
// cell borders: an escaped \| stays in its cell, and the outer pipes are
// optional, so a row that has them starts or ends with an empty cell.
func tableCells(text string) []string {
	var cells []string
	start := 0
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '\\':
			i++
		case '|':
			cells = append(cells, strings.TrimSpace(text[start:i]))
			start = i + 1
		}
	}
	cells = append(cells, strings.TrimSpace(text[start:]))
	if strings.HasPrefix(text, "|") {
		cells = cells[1:]
	}
	if len(cells) > 1 && cells[len(cells)-1] == "" {
		cells = cells[:len(cells)-1]
	}
	return cells
}

// packageNames returns the names the package in dir declares, as a
// glossary row gives them, from the files the build compiles into it.
func packageNames(dir string) (map[string]bool, error) {
	info, err := os.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
		return nil, errNoDirectory
	case err != nil:
		return nil, err
	case !info.IsDir():
		return nil, errNoDirectory
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	names := make(map[string]bool)
	for _, entry := range entries {
		ok, err := inPackage(dir, entry)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, entry.Name()), nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		addNames(names, file)
	}
	return names, nil
}

// inPackage tells whether the build compiles entry, a file of dir, into the
// package. Tests are left out: a name only they declare is not the code's.
// Build constraints and the _ and . prefixes leave a file out as they do for
// the build; generated code stays in.
func inPackage(dir string, entry fs.DirEntry) (bool, error) {
	name := entry.Name()
	if entry.IsDir() || filepath.Ext(name) != ".go" || strings.HasSuffix(name, "_test.go") {
		return false, nil
	}
	return build.Default.MatchFile(dir, name)
}

// addNames adds to names what file declares: a package-level declaration
// by its name, and a method or a field as Type.Member. A method goes only
// with its type, unlike in topLevelNames, so a row cannot name it alone.
func addNames(names map[string]bool, file *ast.File) {
	for _, decl := range file.Decls {
		switch decl := decl.(type) {
		case *ast.FuncDecl:
			name := decl.Name.Name
			if decl.Recv.NumFields() > 0 {
				name = typeName(decl.Recv.List[0].Type) + "." + name
			}
			names[name] = true
		case *ast.GenDecl:
			for _, spec := range decl.Specs {
				for _, name := range specNames(spec) {
					names[name] = true
				}
			}
		}
	}
}

// specNames lists the names spec declares: its constants or variables, or
// its type followed by the type's members as Type.Member.
func specNames(spec ast.Spec) []string {
	switch spec := spec.(type) {
	case *ast.ValueSpec:
		return identNames(spec.Names)
	case *ast.TypeSpec:
		names := []string{spec.Name.Name}
		for _, member := range memberNames(spec.Type) {
			names = append(names, spec.Name.Name+"."+member)
		}
		return names
	}
	return nil
}

// memberNames lists the fields of a struct type and the methods of an
// interface type. An embedded field goes by the name of its type, as Go
// selects it.
func memberNames(expr ast.Expr) []string {
	var members []string
	switch expr := expr.(type) {
	case *ast.StructType:
		for _, field := range expr.Fields.List {
			if len(field.Names) == 0 {
				members = append(members, typeName(field.Type))
			}
			members = append(members, identNames(field.Names)...)
		}
	case *ast.InterfaceType:
		for _, method := range expr.Methods.List {
			members = append(members, identNames(method.Names)...)
		}
	}
	return members
}

// typeName names the type expr refers to, without its package, a pointer
// or type arguments: the name a receiver or an embedded field goes by.
func typeName(expr ast.Expr) string {
	switch expr := expr.(type) {
	case *ast.Ident:
		return expr.Name
	case *ast.SelectorExpr:
		return expr.Sel.Name
	case *ast.StarExpr:
		return typeName(expr.X)
	case *ast.IndexExpr:
		return typeName(expr.X)
	case *ast.IndexListExpr:
		return typeName(expr.X)
	}
	return ""
}

func identNames(idents []*ast.Ident) []string {
	names := make([]string, len(idents))
	for i, ident := range idents {
		names[i] = ident.Name
	}
	return names
}
