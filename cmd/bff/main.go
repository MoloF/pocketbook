// Command bff runs BFF, the clients' REST entry.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/bff"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("bff", bff.Run))
}
