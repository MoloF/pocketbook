package obs

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// handlerBuilders are the slog constructors that write attributes unmasked.
var handlerBuilders = map[string]bool{"NewJSONHandler": true, "NewTextHandler": true}

// Every line a service writes goes through this package's logger, which
// masks personal data: Telemetry.Logger, or NewLogger for a command's last
// line. A command or package that builds its own slog JSON or text handler
// writes an email as it is. TestNewLogger_masksPersonalData checks
// NewLogger, not that the commands call it; this test reads cmd/, internal/
// and pkg/ and finds no other place that builds such a handler.
func TestNewLogger_onlyHandler(t *testing.T) {
	fset := token.NewFileSet()
	var found []string
	for _, root := range []string{"../../cmd", "../../internal", "../../pkg"} {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "testdata" || filepath.Clean(path) == filepath.Clean("../../pkg/obs") {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			built, err := builtHandlers(fset, path)
			found = append(found, built...)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(found) != 0 {
		t.Fatalf("a handler of slog built outside pkg/obs, which writes personal data unmasked:\n%s", strings.Join(found, "\n"))
	}
}

// builtHandlers lists where the Go file at path builds one of
// handlerBuilders.
func builtHandlers(fset *token.FileSet, path string) ([]string, error) {
	file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	slogName := importName(file, "log/slog")
	if slogName == "" {
		return nil, nil
	}
	var found []string
	ast.Inspect(file, func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if pkg, ok := selector.X.(*ast.Ident); ok && pkg.Name == slogName && handlerBuilders[selector.Sel.Name] {
			found = append(found, fset.Position(selector.Pos()).String()+" slog."+selector.Sel.Name)
		}
		return true
	})
	return found, nil
}

// importName returns the name file imports path under, "" when it does not
// import it.
func importName(file *ast.File, path string) string {
	name := ""
	for _, spec := range file.Imports {
		if imported, _ := strconv.Unquote(spec.Path.Value); imported != path {
			continue
		}
		name = filepath.Base(path)
		if spec.Name != nil {
			name = spec.Name.Name
		}
	}
	return name
}
