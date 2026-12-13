package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// feedStopCodeEnv is the exit code of the stand-in feed-simulator when it is
// asked to stop; 0 unless set.
const feedStopCodeEnv = "SOAK_TEST_FEED_STOP_CODE"

// selectionsOf serves /metrics of a service whose copy of the line holds the
// number of selections the counter shows. line says whether it is
// line-service, whose /metrics look different from the service's.
func selectionsOf(t *testing.T, line bool, selections *atomic.Int64) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		now := float64(time.Now().UnixNano()) / float64(time.Second)
		if line {
			_, _ = io.WriteString(w, fmt.Sprintf(lineMetricsFormat, selections.Load(), now))
			return
		}
		_, _ = io.WriteString(w, processMetricsText+fmt.Sprintf(ledgerMetricsFormat, 0, now, selections.Load()))
	}))
	t.Cleanup(server.Close)
	return server.URL + "/metrics"
}

// writeCatalog puts the entries of a catalog into the Redis of the package
// as line-service writes them: one key a match, and the index of the
// matches.
func writeCatalog(t *testing.T, matches map[string]catalogMatch) {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr: theStand.RedisAddr(t), Username: "line", Password: theStand.RedisPassword(t, "line"),
		PoolSize: 1, DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	index := &linev1.CatalogIndex{}
	for id, match := range matches {
		index.EventIds = append(index.EventIds, id)
		entry := &linev1.CatalogEvent{EventId: id}
		for marketID, market := range match {
			entry.Markets = append(entry.Markets, &linev1.CatalogEvent_Market{
				MarketId: marketID, Status: market.Status, SelectionIds: market.Selections,
			})
		}
		value, err := proto.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Set(ctx, catalogEventPrefix+id, value, 0).Err(); err != nil {
			t.Fatalf("write the entry of the match %s: %v", id, err)
		}
	}
	value, err := proto.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, catalogIndexKey, value, 0).Err(); err != nil {
		t.Fatalf("write the index of the catalog: %v", err)
	}
}

// startStandInFeed starts the test binary as feed-simulator and returns it
// once it answers its /healthz: a child that has not reached its handler of
// SIGTERM yet would be killed by the signal instead of exiting with its own
// code.
func startStandInFeed(t *testing.T, stopCode string) *child {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}
	addr := freeAddr(t)
	env := append(withoutVariables(os.Environ(), secretVariables...),
		childEnv+"=1",
		"FEED_HTTP_ADDR="+addr,
		"FEED_SEED=7",
		feedStopCodeEnv+"="+stopCode,
		// A binary built with the race detector would otherwise sleep for a
		// second before each clean exit.
		"GORACE=atexit_sleep_ms=0")
	feed, err := startChild(filepath.Join(t.TempDir(), "feed.log"), stopGrace, env, self)
	if err != nil {
		t.Fatalf("start the stand-in feed-simulator: %v", err)
	}
	t.Cleanup(feed.halt)

	client := newClient()
	t.Cleanup(client.CloseIdleConnections)
	if err := waitReady(context.Background(), client, feed, feedProcess, "http://"+addr+"/healthz", startTimeout); err != nil {
		t.Fatalf("the stand-in feed-simulator did not start: %v", err)
	}
	return feed
}

// RM-0006: at the end of a run the harness stops the feed, waits for the
// markets it kept live to close, compares the catalog in Redis with the line
// it has read, and waits for both copies of the line to empty. Each step
// that does not happen is a failure of the run.
func TestTheEndOfTheChain(t *testing.T) {
	// The line of the test: one match of one market with two selections.
	theLine := []lineRecord{
		{Selection: "s1", Event: "e1", Market: "m1", Status: open, Version: 1},
		{Selection: "s2", Event: "e1", Market: "m1", Status: open, Version: 1},
	}
	// closed is the same line once the results have come.
	closedLine := []lineRecord{
		{Selection: "s1", Event: "e1", Market: "m1", Status: closed, Version: 2},
		{Selection: "s2", Event: "e1", Market: "m1", Status: closed, Version: 2},
	}
	theCatalog := map[string]catalogMatch{"e1": {"m1": {Status: closed, Selections: []string{"s1", "s2"}}}}

	tests := []struct {
		name string
		// records are what the harness has read of line.odds by the end.
		records []lineRecord
		// catalog is what Redis holds.
		catalog map[string]catalogMatch
		// selections is what both copies of the line report; they are
		// emptied while finish runs unless keepTheLine is set.
		keepTheLine bool
		feedStop    string
		// What finish must find.
		wantMismatches int
		wantFailure    string
	}{
		{
			name:    "the markets closed, the catalog holds the line and both copies empty",
			records: closedLine,
			catalog: theCatalog,
		},
		{
			name:           "a match the catalog does not have is a mismatch",
			records:        closedLine,
			catalog:        map[string]catalogMatch{},
			wantMismatches: 1,
		},
		{
			name:           "a status the catalog has wrong is a mismatch",
			records:        closedLine,
			catalog:        map[string]catalogMatch{"e1": {"m1": {Status: open, Selections: []string{"s1", "s2"}}}},
			wantMismatches: 1,
		},
		{
			name:        "a market that never closes fails the run",
			records:     theLine,
			catalog:     theCatalog,
			wantFailure: "selections of the line are still open",
		},
		{
			name:        "a line that does not empty fails the run",
			records:     closedLine,
			catalog:     theCatalog,
			keepTheLine: true,
			wantFailure: "the line did not empty",
		},
		{
			name:        "a feed that does not stop cleanly fails the run",
			records:     closedLine,
			catalog:     theCatalog,
			feedStop:    "3",
			wantFailure: "feed-simulator did not stop cleanly",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			theStand.FlushRedis(ctx, t)
			writeCatalog(t, tt.catalog)

			harnessRedis, err := openRedis(ctx, config{
				RedisAddr: theStand.RedisAddr(t), RedisUser: "line_load",
				RedisPassword: theStand.RedisPassword(t, "line_load"), RedisPoolSize: 2,
			})
			if err != nil {
				t.Fatalf("openRedis: %v", err)
			}
			defer harnessRedis.close()

			var ofLine, ofService atomic.Int64
			ofLine.Store(2)
			ofService.Store(2)
			c := &chainRun{
				feed:           startStandInFeed(t, tt.feedStop),
				feedLog:        "feed.log",
				lineMetricsURL: selectionsOf(t, true, &ofLine),
				watch:          &lineWatch{view: newLineView()},
				redis:          harnessRedis,
				// Short waits: the test must not sit out the limits of a run.
				closeWait:        300 * time.Millisecond,
				emptyWait:        300 * time.Millisecond,
				catalogSyncEvery: 10 * time.Millisecond,
			}
			for _, record := range tt.records {
				c.watch.view.apply(record, time.Now().Add(-time.Minute))
			}
			if !tt.keepTheLine {
				// The tombstones reach both copies while finish waits.
				time.AfterFunc(100*time.Millisecond, func() { ofLine.Store(0); ofService.Store(0) })
			}

			client := newClient()
			defer client.CloseIdleConnections()
			c.finish(ctx, client, selectionsOf(t, false, &ofService), log.New(io.Discard, "", 0))

			if len(c.mismatches) != tt.wantMismatches {
				t.Errorf("the comparison of the catalog found %v, want %d mismatches", c.mismatches, tt.wantMismatches)
			}
			if tt.wantFailure == "" {
				if len(c.failures) != 0 {
					t.Errorf("finish found the failures %q, want none", c.failures)
				}
				return
			}
			if len(c.failures) == 0 || !strings.Contains(strings.Join(c.failures, "\n"), tt.wantFailure) {
				t.Errorf("finish found the failures %q, want one with %q", c.failures, tt.wantFailure)
			}
		})
	}
}

// The catalog the harness reads is the one line-service wrote: the index
// names the matches and the entries carry their markets.
func TestReadTheCatalogOfTheStand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	theStand.FlushRedis(ctx, t)

	harnessRedis, err := openRedis(ctx, config{
		RedisAddr: theStand.RedisAddr(t), RedisUser: "line_load",
		RedisPassword: theStand.RedisPassword(t, "line_load"), RedisPoolSize: 2,
	})
	if err != nil {
		t.Fatalf("openRedis: %v", err)
	}
	defer harnessRedis.close()

	t.Run("no catalog at all is no match", func(t *testing.T) {
		got, err := harnessRedis.catalog(ctx)
		if err != nil || len(got) != 0 {
			t.Errorf("catalog = %v, %v; want nothing and no error", got, err)
		}
	})

	t.Run("the matches of the index with their markets", func(t *testing.T) {
		want := map[string]catalogMatch{
			"e1": {
				"m1": {Status: open, Selections: []string{"s1", "s2"}},
				"m2": {Status: closed, Selections: []string{"s3"}},
			},
			"e2": {"m1": {Status: suspended, Selections: []string{"s4"}}},
		}
		writeCatalog(t, want)
		got, err := harnessRedis.catalog(ctx)
		if err != nil {
			t.Fatalf("catalog: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("catalog = %v, want %v", got, want)
		}
		if mismatches := compareCatalogs(want, got); len(mismatches) != 0 {
			t.Errorf("the catalog read back differs: %v", mismatches)
		}
	})

	// The two matches of the catalog above, its index, and two names of
	// the history: the keys beside the catalog are the names.
	t.Run("the keys beside the catalog", func(t *testing.T) {
		admin := redis.NewClient(&redis.Options{
			Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin"),
		})
		defer func() { _ = admin.Close() }()
		for _, key := range []string{"catalog:selection:s1", "catalog:event-name:e1"} {
			if err := admin.Set(ctx, key, "a name", time.Hour).Err(); err != nil {
				t.Fatal(err)
			}
		}
		got, err := harnessRedis.keysBesideTheCatalog(ctx)
		if err != nil || got != 2 {
			t.Errorf("keysBesideTheCatalog = %v, %v; want the 2 names", got, err)
		}
	})

	t.Run("the memory of the server is a number of bytes", func(t *testing.T) {
		used, err := harnessRedis.usedMemory(ctx)
		if err != nil {
			t.Fatalf("usedMemory: %v", err)
		}
		if used <= 0 || used > 4*1024*bytesInMiB {
			t.Errorf("used_memory = %v bytes, want a sensible number", used)
		}
	})
}

// The user of the harness may read the catalog and ask INFO, and nothing
// else: a password that is wrong is a refusal before anything is started.
func TestOpenRedisRefuses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	_, err := openRedis(ctx, config{
		RedisAddr: theStand.RedisAddr(t), RedisUser: "line_load",
		RedisPassword: passwordOfTheTest, RedisPoolSize: 2,
	})
	if err == nil {
		t.Fatal("openRedis succeeded with a password that is not the user's, want an error")
	}
	if strings.Contains(err.Error(), passwordOfTheTest) {
		t.Errorf("the error shows the password: %q", err)
	}
	if !strings.Contains(err.Error(), redisPasswordVariable) {
		t.Errorf("the error = %q, want it to name %s", err, redisPasswordVariable)
	}
}

// The keys of the server are those of every database of INFO keyspace; an
// empty server lists none.
func TestKeysOf(t *testing.T) {
	tests := []struct {
		name    string
		info    string
		want    float64
		wantErr bool
	}{
		{name: "one database", info: "# Keyspace\r\ndb0:keys=1250,expires=1240,avg_ttl=21599000,subexpiry=0\r\n", want: 1250},
		{name: "two databases", info: "# Keyspace\r\ndb0:keys=10,expires=0,avg_ttl=0\r\ndb3:keys=5,expires=5,avg_ttl=9\r\n", want: 15},
		{name: "an empty server", info: "# Keyspace\r\n", want: 0},
		{name: "keys that are no number", info: "db0:keys=many,expires=0\r\n", wantErr: true},
		{name: "a database without keys", info: "db0:expires=3,avg_ttl=0\r\n", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := keysOf(tt.info)
			if (err != nil) != tt.wantErr {
				t.Fatalf("keysOf error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Errorf("keysOf = %v, want %v", got, tt.want)
			}
		})
	}
}

// used_memory is read out of the lines of INFO.
func TestUsedMemoryOf(t *testing.T) {
	tests := []struct {
		name    string
		info    string
		want    float64
		wantErr bool
	}{
		{
			name: "the section of the memory",
			info: "# Memory\r\nused_memory:1048576\r\nused_memory_human:1.00M\r\nmaxmemory:0\r\n",
			want: 1048576,
		},
		{name: "one line", info: "used_memory:42", want: 42},
		{name: "no used_memory", info: "# Memory\r\nmaxmemory:0\r\n", wantErr: true},
		{name: "a value that is not a number", info: "used_memory:plenty\r\n", wantErr: true},
		{name: "nothing at all", info: "", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := usedMemoryOf(tt.info)
			if (err != nil) != tt.wantErr {
				t.Fatalf("usedMemoryOf error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Errorf("usedMemoryOf = %v, want %v", got, tt.want)
			}
		})
	}
}
