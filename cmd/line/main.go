// Command line runs line-service.
package main

import (
	"os"

	"github.com/MoloF/pocketbook/internal/line"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func main() {
	os.Exit(svc.Main("line-service", line.Run))
}
