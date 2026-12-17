// Command wallet runs wallet-service.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("wallet-service", app.Run))
}
