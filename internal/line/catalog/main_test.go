package catalog

import (
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/shopspring/decimal"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/internal/line/linetest"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../../.."

// theStand is the Redis of the package: Redis of the image of the stand with
// its redis.conf and users.acl. It is set by TestMain.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: a closed
// catalog has closed its connections.
func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Redis: true},
		func(stand *standtest.Stand) { theStand = stand }))
}

// testConfig is the catalog's configuration in a test: the package's Redis
// under line-service's user, with the stand's pool and timeout.
func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		Addr:     theStand.RedisAddr(t),
		User:     "line",
		Password: theStand.RedisPassword(t, "line"),
		PoolSize: 4,
		Timeout:  2 * time.Second,
		Interval: time.Second,
		NamesTTL: time.Hour,
	}
}

// openTestCatalog opens the catalog of the line, closed when the test ends.
func openTestCatalog(t *testing.T, cfg Config, l *line.Line) *Catalog {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	c := New(cfg, l, logger, watchdog)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// describedLine returns a line that holds the match open and described.
func describedLine(t *testing.T, m linetest.Match) *line.Line {
	t.Helper()
	start := linetest.Start
	l := line.New(decimal.RequireFromString("0.05"), 10*time.Second, 30*time.Second, 10*time.Minute)
	for i := range 2 {
		for j := range 2 {
			c, err := l.OnOdds(m.Odds(i, j, "2.00", 1, start), start)
			if err != nil {
				t.Fatal(err)
			}
			l.Commit(c, len(c.Writes), start)
		}
	}
	if _, err := l.OnDescription(m.Description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start), start); err != nil {
		t.Fatal(err)
	}
	return l
}

// redisAs returns a client of the package's Redis as one of the stand's ACL
// users, closed when the test ends.
func redisAs(t *testing.T, user string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr:                     theStand.RedisAddr(t),
		Username:                 user,
		Password:                 theStand.RedisPassword(t, user),
		PoolSize:                 1,
		MaxRetries:               -1,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}
