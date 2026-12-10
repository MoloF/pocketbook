package standtest

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The root of the repository and its Makefile, from the directory of this
// package.
const (
	repoRoot = "../.."
	makefile = repoRoot + "/Makefile"
)

// The line of the recipe of `make migrate` that names the connection string
// of a service and the shared packages whose tables the service uses.
var recipeLine = regexp.MustCompile(`(?m)^\t\t\t([a-z-]+)\) variable=[A-Z_]+; packages="([a-z ]*)" ;; \\$`)

// The tests build their databases with ServiceHistories, the stand builds
// its own with the recipe of `make migrate`. This test holds the two
// together: the same directories, the same version tables, the same order.
func TestHistoriesAreTheOnesOfTheRecipe(t *testing.T) {
	content, err := os.ReadFile(makefile)
	if err != nil {
		t.Fatal(err)
	}
	recipe := string(content)

	// How the recipe names the directory and the version table of a
	// history: goose is called with these words, make variables and all.
	for _, words := range []string{
		`package_dir="$(MIGRATIONS_ROOT)/pkg/$$package/migrations"`,
		`-dir "$$package_dir" -table "$$service.goose_db_version_$$package"`,
		`for dir in "$(MIGRATIONS_ROOT)"/internal/*/migrations; do`,
		`-dir "$$dir" -table "$$service.goose_db_version"`,
	} {
		if !strings.Contains(recipe, words) {
			t.Errorf("the recipe of migrate in %s no longer says %q: ServiceHistories and PackageHistory name the histories that way", makefile, words)
		}
	}

	services := recipeLine.FindAllStringSubmatch(recipe, -1)
	if len(services) == 0 {
		t.Fatalf("%s: no line of the recipe of migrate names the packages of a service", makefile)
	}
	for _, line := range services {
		service, packages := line[1], strings.Fields(line[2])
		t.Run(service, func(t *testing.T) {
			if !slices.IsSorted(packages) {
				t.Errorf("the recipe lists the packages of %s as %v, want them by alphabet", service, packages)
			}

			histories := ServiceHistories(service, packages...)
			if len(histories) != len(packages)+1 {
				t.Fatalf("ServiceHistories returned %d histories for %d packages, want one more: the history of the service", len(histories), len(packages))
			}
			for i, pkg := range packages {
				want := History{Dir: "pkg/" + pkg + "/migrations", Table: service + ".goose_db_version_" + pkg}
				if histories[i] != want {
					t.Errorf("history %d of %s = %+v, want %+v", i, service, histories[i], want)
				}
			}
			own := History{Dir: "internal/" + service + "/migrations", Table: service + ".goose_db_version"}
			if last := histories[len(histories)-1]; last != own {
				t.Errorf("the last history of %s = %+v, want its own, %+v", service, last, own)
			}

			// The recipe skips a package that has no migrations in the tree
			// it is given, which is right for a tree of an older main and
			// would hide a mistyped name in this one.
			for _, history := range histories {
				files, err := filepath.Glob(filepath.Join(repoRoot, history.Dir, "*.sql"))
				if err != nil {
					t.Fatal(err)
				}
				if len(files) == 0 {
					t.Errorf("%s holds no migrations: the recipe of migrate would apply nothing for it", history.Dir)
				}
			}
		})
	}
}
