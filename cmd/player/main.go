// Command player runs player-service, the one place that keeps the players'
// personal data.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/player"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("player-service", player.Run))
}
