// Command bff runs BFF, the REST entry of the clients.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/bff"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("bff", bff.Run))
}
