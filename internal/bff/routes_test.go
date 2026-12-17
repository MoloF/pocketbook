package bff

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// routesFile lists BFF's routes, one "METHOD /path" a line, for the web
// e2e: it checks that the site and back-office tests called each route
// through web-proxy (AC-100011).
const routesFile = "testdata/routes.txt"

// The e2e runs BFF in its dev profile, so the file lists that table. A new
// route fails this test until the file names it.
func TestRoutesFileMatchesRouteTable(t *testing.T) {
	var want strings.Builder
	for _, rt := range (&api{cfg: Config{Profile: profileDev}}).routeTable() {
		fmt.Fprintf(&want, "%s %s\n", rt.Method, rt.Path)
	}
	got, err := os.ReadFile(routesFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want.String() {
		t.Errorf("%s is not the route table; write it as:\n%s", routesFile, want.String())
	}
}
