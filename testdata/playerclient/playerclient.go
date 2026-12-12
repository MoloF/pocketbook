// Package playerclient makes a client of the gRPC API of player-service
// outside BFF on purpose: once. Only BFF calls player-service (MEC-BFF), and
// `make lint` fails unless forbidigo rejects the call.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package playerclient

import (
	"google.golang.org/grpc"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// Client is the client BFF alone may make.
func Client(conn *grpc.ClientConn) playerv1.PlayerServiceClient {
	return playerv1.NewPlayerServiceClient(conn)
}
