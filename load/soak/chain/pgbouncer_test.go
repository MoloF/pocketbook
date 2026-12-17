package chain

import (
	"slices"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// The pools whose waits a run judges are those its connection strings lead
// to, and a run that judges them needs the console.
func TestPoolsToWatch(t *testing.T) {
	const (
		service = "postgres://wallet:" + soaktest.PasswordOfTheTest + "@127.0.0.1:6432/wallet?sslmode=disable"
		worker  = "postgres://wallet:" + soaktest.PasswordOfTheTest + "@127.0.0.1:6432/wallet_worker?sslmode=disable"
		load    = "postgres://wallet:" + soaktest.PasswordOfTheTest + "@127.0.0.1:6432/wallet_load?sslmode=disable"
		console = "postgres://pgbouncer_stats:" + soaktest.PasswordOfTheTest + "@127.0.0.1:6432/pgbouncer?sslmode=disable"
	)
	withBets := profile.Profile{Name: "soak", BetRate: 50, ReadRate: 20, FeedRate: 100, PlayerRate: 1}
	requestsOnly := profile.Profile{Name: "smoke"}
	tests := []struct {
		name    string
		cfg     Config
		p       profile.Profile
		want    []measure.PoolKey
		wantErr string
	}{
		{
			name: "the requests, the background and the harness",
			cfg:  Config{ServiceDSN: service, WorkerDSN: worker, LoadDSN: load, StatsDSN: console},
			p:    withBets,
			want: []measure.PoolKey{{Database: "wallet", User: "wallet"}, {Database: "wallet_worker", User: "wallet"}, {Database: "wallet_load", User: "wallet"}},
		},
		{
			// The harness opens no pool of its own then.
			name: "a profile without bets",
			cfg:  Config{ServiceDSN: service, WorkerDSN: worker, LoadDSN: load, StatsDSN: console},
			p:    requestsOnly,
			want: []measure.PoolKey{{Database: "wallet", User: "wallet"}, {Database: "wallet_worker", User: "wallet"}},
		},
		{
			// The tests give every connection string the one database of
			// the test.
			name: "strings that lead to one pool watch it once",
			cfg:  Config{ServiceDSN: load, WorkerDSN: load, LoadDSN: load, StatsDSN: console},
			p:    withBets,
			want: []measure.PoolKey{{Database: "wallet_load", User: "wallet"}},
		},
		{name: "no console", cfg: Config{ServiceDSN: service, LoadDSN: load}, p: withBets, wantErr: "PGBOUNCER_STATS_DSN is not set"},
		{name: "no pool to watch", cfg: Config{LoadDSN: load, StatsDSN: console}, p: requestsOnly, wantErr: "no connection string of the run leads there"},
		{
			name:    "a connection string of the service that is not one",
			cfg:     Config{ServiceDSN: "user=wallet password = " + soaktest.PasswordOfTheTest + " host", StatsDSN: console},
			p:       requestsOnly,
			wantErr: "WALLET_POSTGRES_DSN is not a connection string of PostgreSQL",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := PoolsToWatch(tt.cfg, tt.p)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("poolsToWatch = %v, %v, want an error with %q", got, err, tt.wantErr)
				}
				if strings.Contains(err.Error(), soaktest.PasswordOfTheTest) {
					t.Errorf("the error shows the password: %q", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("poolsToWatch: %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("poolsToWatch = %v, want %v", got, tt.want)
			}
		})
	}
}
