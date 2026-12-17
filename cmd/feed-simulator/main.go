// Command feed-simulator runs feed-simulator.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/feedsim"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("feed-simulator", feedsim.Run))
}
