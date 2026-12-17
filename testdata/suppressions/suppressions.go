// Package suppressions silences the style checks in every form the linters
// take, a form per line, and `make style` has to find each one. The last
// line silences another linter, which the main configuration allows, and
// must not be found.
package suppressions

//nolint:gocognit // A style linter by name.
func byName() {}

//nolint:errcheck,funlen // A style linter in a list.
func inList() {}

//nolint:all // Every linter at once.
func everyLinter() {}

//revive:disable:exported
func Disabled() {}

//revive:disable-next-line
func NextLine() {}

//gocognit:ignore
func cognitive() {}

//gocyclo:ignore
func cyclomatic() {}

//nolint:errcheck // Not a style linter.
func otherLinter() {}
