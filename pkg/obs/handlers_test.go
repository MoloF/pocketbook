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

// T-0015 AC-05, round 2 (tester): every line a service writes goes through
// the logger of this package, which masks personal data: Telemetry.Logger,
// and NewLogger for the last line of a command. A command or a package that
// builds a JSON or text handler of slog itself writes an email as it is.
// TestStartupLoggerMasksPersonalData checks NewLogger, not that the commands
// call it; this test reads the code of cmd/, internal/ and pkg/ and finds no
// other place that builds such a handler.
func TestOnlyObsBuildsALogHandler(t *testing.T) {
	forbidden := map[string]bool{"NewJSONHandler": true, "NewTextHandler": true}
	files := token.NewFileSet()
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
			file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			slogName := ""
			for _, spec := range file.Imports {
				if importPath, _ := strconv.Unquote(spec.Path.Value); importPath == "log/slog" {
					slogName = "slog"
					if spec.Name != nil {
						slogName = spec.Name.Name
					}
				}
			}
			if slogName == "" {
				return nil
			}
			ast.Inspect(file, func(node ast.Node) bool {
				selector, ok := node.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				if pkg, ok := selector.X.(*ast.Ident); ok && pkg.Name == slogName && forbidden[selector.Sel.Name] {
					found = append(found, files.Position(selector.Pos()).String()+" slog."+selector.Sel.Name)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(found) != 0 {
		t.Fatalf("a handler of slog built outside pkg/obs, which writes personal data unmasked:\n%s", strings.Join(found, "\n"))
	}
}
