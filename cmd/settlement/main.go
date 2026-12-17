// Command settlement runs settlement-service, which settles the accepted
// bets by the results of the feed.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/settlement"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("settlement-service", settlement.Run))
}
