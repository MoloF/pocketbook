// Command realtime runs realtime-service, which shows the clients the line
// and their own events over WebSocket.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/realtime"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("realtime", realtime.Run))
}
