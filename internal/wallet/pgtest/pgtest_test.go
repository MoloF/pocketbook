package pgtest

import (
	"os"
	"strings"
	"testing"
)

// composeFile is the stand of `make up`, from the directory of this package.
const composeFile = "../../../deploy/compose/compose.yaml"

func TestImageIsTheOneOfTheStand(t *testing.T) {
	compose, err := os.ReadFile(composeFile)
	if err != nil {
		t.Fatal(err)
	}
	want := "    image: " + Image + "\n"
	if !strings.Contains(string(compose), want) {
		t.Errorf("%s has no line %q: the tests run on another PostgreSQL than the stand", composeFile, strings.TrimSpace(want))
	}
}
