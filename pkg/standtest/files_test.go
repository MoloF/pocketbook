package standtest

import (
	"maps"
	"os"
	"strings"
	"testing"
)

// composeFile is the stand of `make up`, from this package's directory.
const composeFile = "../../deploy/compose/compose.yaml"

func readCompose(t *testing.T) string {
	t.Helper()
	return readFile(t, composeFile)
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// fileEdit breaks one rule in a copy of the stand's files: it replaces old,
// which the file holds exactly once, with new.
type fileEdit struct {
	name string
	file string // a key of the files the check reads
	old  string
	new  string
	want string // part of the check's error
}

// checkCatches applies each edit alone to a copy of files and wants check to
// name the rule the edit breaks.
func checkCatches(t *testing.T, check func(files map[string]string) error, files map[string]string, edits []fileEdit) {
	t.Helper()
	for _, tt := range edits {
		t.Run(tt.name, func(t *testing.T) {
			original := files[tt.file]
			if n := strings.Count(original, tt.old); n != 1 {
				t.Fatalf("the %s file has %d of %q, want one: the row no longer breaks what it says", tt.file, n, tt.old)
			}
			broken := maps.Clone(files)
			broken[tt.file] = strings.Replace(original, tt.old, tt.new, 1)
			err := check(broken)
			if err == nil {
				t.Fatal("the check passed, want the broken rule")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("the check said %q, want it to say %q", err, tt.want)
			}
		})
	}
}
