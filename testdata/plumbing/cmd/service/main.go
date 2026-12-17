// Command service traps its signals by hand, as the main of a service must
// not: it lives under a directory cmd/. `make lint` runs the linter on it
// and fails unless forbidigo rejects the call.
//
// The go tool skips directories named testdata, so this command is never
// built, tested or linted together with the rest of the module.
package main

import (
	"context"
	"os"
	"os/signal"
)

func main() {
	_, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	stop()
}
