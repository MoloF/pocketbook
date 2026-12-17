package main

import (
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/report"
)

func TestWithoutSiteNote(t *testing.T) {
	md := report.Report{Profile: "soak", Host: report.ThisHost(), Notes: []string{withoutSiteNote}}.Markdown()
	if !strings.Contains(md, "The site did not run (SITE=off)") {
		t.Errorf("the report has no line on the site that did not run:\n%s", md)
	}
}
