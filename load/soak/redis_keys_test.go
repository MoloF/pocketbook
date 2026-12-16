package main

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The keys of a run are counted live (line_names_keys_end): many names of
// the history with a TTL of six hours beside counters of BFF that expired a
// moment ago, which the server has not reclaimed yet. DBSIZE, like INFO
// keyspace, still counts the counters; the count of the harness must not.
func TestLiveKeysLeavesOutExpiredOnes(t *testing.T) {
	ctx := context.Background()
	redis, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:      "redis:8.12.2",
			WaitingFor: wait.ForLog("Ready to accept connections"),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("start Redis: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(redis) })

	cli := func(ctx context.Context, args ...string) ([]byte, error) {
		_, out, err := redis.Exec(ctx, append([]string{"redis-cli"}, args...), tcexec.Multiplexed())
		if err != nil {
			return nil, err
		}
		return io.ReadAll(out)
	}
	// The count of the harness, inside the container: the script of the
	// stand without the user admin, which this server has not.
	inside := func(ctx context.Context) ([]byte, error) {
		_, out, err := redis.Exec(ctx, []string{"sh", "-c", strings.Replace(countLiveKeys, "--user admin ", "", 1)}, tcexec.Multiplexed())
		if err != nil {
			return nil, err
		}
		return io.ReadAll(out)
	}
	run := func(script string) {
		t.Helper()
		if code, out, err := redis.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed()); err != nil || code != 0 {
			text, _ := io.ReadAll(out)
			t.Fatalf("%s: exit %d, %v: %s", script, code, err, text)
		}
	}
	run(`for i in $(seq 1 30000); do echo "SET catalog:selection:$i x EX 21600"; done | redis-cli --pipe`)
	run(`for i in $(seq 1 2000); do echo "SET ratelimit:p$i:1 1 PX 100"; done | redis-cli --pipe`)
	run(`sleep 1`)

	size, err := cli(ctx, "dbsize")
	if err != nil {
		t.Fatalf("dbsize: %v", err)
	}
	if string(size) == "30000\n" {
		t.Skip("the server reclaimed the expired counters at once: nothing to tell apart")
	}
	got, err := liveKeys(ctx, inside)
	if err != nil {
		t.Fatalf("liveKeys: %v", err)
	}
	if got != 30000 {
		t.Errorf("liveKeys = %v with DBSIZE %s, want the 30000 live keys", got, size)
	}
}

// adminScan stands for the count inside the container of Redis of the
// stand, on the server of the tests: its live keys, counted by SCAN as the
// user admin, printed as wc prints them.
func adminScan(t testing.TB) keyCounter {
	admin := redis.NewClient(&redis.Options{Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin")})
	t.Cleanup(func() { _ = admin.Close() })
	return func(ctx context.Context) ([]byte, error) {
		count := 0
		keys := admin.Scan(ctx, 0, "", 1000).Iterator()
		for range keys.Vals(ctx) {
			count++
		}
		return []byte(fmt.Sprintf("%7d\n", count)), keys.Err()
	}
}
