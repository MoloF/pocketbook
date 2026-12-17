// Package service writes the plumbing of a process by hand, as a service
// must not: it lives under a directory internal/ and calls each constructor
// the blocks of pkg/ wrap. `make lint` runs the linter on it and fails
// unless forbidigo rejects every call.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package service

import (
	"context"
	"os"
	"os/signal"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"google.golang.org/grpc"
)

// Start makes a signal context, a pool, a gRPC server and an admin client
// of Kafka.
func Start(ctx context.Context, config *pgxpool.Config) {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	_, _ = pgxpool.NewWithConfig(ctx, config)
	_ = grpc.NewServer()
	_ = kadm.NewClient(nil)
}
