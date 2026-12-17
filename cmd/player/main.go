// Command player runs player-service, the one place of the personal data of
// the players.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/player"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("player-service", player.Run))
}
