package chain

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

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// selectionsOf serves the /metrics of a service whose line copy holds as
// many selections as the counter shows. line says whether it is
// line-service, whose /metrics differ from wallet-service's.
func selectionsOf(t *testing.T, line bool, selections *atomic.Int64) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		now := float64(time.Now().UnixNano()) / float64(time.Second)
		if line {
			_, _ = io.WriteString(w, fmt.Sprintf(soaktest.LineMetricsFormat, selections.Load(), now))
			return
		}
		_, _ = io.WriteString(w, soaktest.ProcessMetricsText+fmt.Sprintf(soaktest.LedgerMetricsFormat, 0, now, selections.Load()))
	}))
	t.Cleanup(server.Close)
	return server.URL + "/metrics"
}

// startStandInFeed starts the test binary as feed-simulator and returns it
// once it answers /healthz: a child that has not reached its SIGTERM
// handler yet would be killed by the signal instead of exiting with its own
// code.
func startStandInFeed(t *testing.T, stopCode string) *Child {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}
	addr := soaktest.FreeAddr(t)
	env := append(WithoutVariables(os.Environ(), SecretVariables...),
		standInFeedEnv+"="+addr,
		feedStopCodeEnv+"="+stopCode,
		// A binary built with the race detector would otherwise sleep for a
		// second before each clean exit.
		"GORACE=atexit_sleep_ms=0")
	feed, err := StartChild(filepath.Join(t.TempDir(), "feed.log"), StopGrace, false, env, self)
	if err != nil {
		t.Fatalf("start the stand-in feed-simulator: %v", err)
	}
	t.Cleanup(feed.Halt)

	client := harness.NewClient()
	t.Cleanup(client.CloseIdleConnections)
	if err := WaitReady(context.Background(), client, feed, measure.FeedProcess, "http://"+addr+"/healthz", StartTimeout); err != nil {
		t.Fatalf("the stand-in feed-simulator did not start: %v", err)
	}
	return feed
}

// At the end of a run the harness stops the feed, waits for the markets it
// kept live to close, compares the Redis catalog with the line it read, and
// waits for both line copies to empty. A step that does not happen fails
// the run.
func TestRun_finish(t *testing.T) {
	// The test's line: one match, one market, two selections.
	theLine := []measure.LineRecord{
		{Selection: "s1", Event: "e1", Market: "m1", Status: linev1.MarketStatus_MARKET_STATUS_OPEN, Version: 1},
		{Selection: "s2", Event: "e1", Market: "m1", Status: linev1.MarketStatus_MARKET_STATUS_OPEN, Version: 1},
	}
	// closed is the same line once the results have come.
	closedLine := []measure.LineRecord{
		{Selection: "s1", Event: "e1", Market: "m1", Status: linev1.MarketStatus_MARKET_STATUS_CLOSED, Version: 2},
		{Selection: "s2", Event: "e1", Market: "m1", Status: linev1.MarketStatus_MARKET_STATUS_CLOSED, Version: 2},
	}
	theCatalog := map[string]measure.CatalogMatch{"e1": {"m1": {Status: linev1.MarketStatus_MARKET_STATUS_CLOSED, Selections: []string{"s1", "s2"}}}}

	tests := []struct {
		name string
		// records are what the harness read from line.odds by the end.
		records []measure.LineRecord
		// catalog is what Redis holds.
		catalog map[string]measure.CatalogMatch
		// selections is what both line copies report; they are emptied
		// while finish runs unless keepTheLine is set.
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
			catalog:        map[string]measure.CatalogMatch{},
			wantMismatches: 1,
		},
		{
			name:           "a status the catalog has wrong is a mismatch",
			records:        closedLine,
			catalog:        map[string]measure.CatalogMatch{"e1": {"m1": {Status: linev1.MarketStatus_MARKET_STATUS_OPEN, Selections: []string{"s1", "s2"}}}},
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
			soaktest.WriteCatalog(t, theStand, catalogEntries(tt.catalog)...)

			harnessRedis, err := measure.OpenRedis(ctx, measure.RedisConfig{
				Addr: theStand.RedisAddr(t), User: "line_load", Keys: soaktest.AdminScan(t, theStand),
				Password: theStand.RedisPassword(t, "line_load"), PoolSize: 2,
			})
			if err != nil {
				t.Fatalf("openRedis: %v", err)
			}
			defer harnessRedis.Close()

			var ofLine, ofService atomic.Int64
			ofLine.Store(2)
			ofService.Store(2)
			c := &Run{
				feed:           startStandInFeed(t, tt.feedStop),
				feedLog:        "feed.log",
				lineMetricsURL: selectionsOf(t, true, &ofLine),
				watch:          &measure.LineWatch{},
				redis:          harnessRedis,
				// Short waits: the test must not sit out a run's limits.
				closeWait:        300 * time.Millisecond,
				emptyWait:        300 * time.Millisecond,
				catalogSyncEvery: 10 * time.Millisecond,
			}
			for _, record := range tt.records {
				c.watch.Apply(record, time.Now().Add(-time.Minute))
			}
			if !tt.keepTheLine {
				// The tombstones reach both copies while finish waits.
				time.AfterFunc(100*time.Millisecond, func() { ofLine.Store(0); ofService.Store(0) })
			}

			client := harness.NewClient()
			defer client.CloseIdleConnections()
			c.Finish(ctx, client, selectionsOf(t, false, &ofService), log.New(io.Discard, "", 0))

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

// catalogEntries is the catalog as line-service writes it to Redis.
func catalogEntries(catalog map[string]measure.CatalogMatch) []*linev1.CatalogEvent {
	entries := make([]*linev1.CatalogEvent, 0, len(catalog))
	for id, match := range catalog {
		entry := &linev1.CatalogEvent{EventId: id}
		for marketID, market := range match {
			entry.Markets = append(entry.Markets, &linev1.CatalogEvent_Market{
				MarketId: marketID, Status: market.Status, SelectionIds: market.Selections,
			})
		}
		entries = append(entries, entry)
	}
	return entries
}

// A broker that does not answer leaves a note and no change of the Kafka
// log to report. Without the start the end is not read, so one cause leaves
// one note.
func TestRun_kafkaLogUnread(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	// Nothing listens on port 1.
	c := &Run{broker: "127.0.0.1:1"}
	c.kafkaAtStart = c.readKafkaLog(ctx, "at the start")
	c.ReadKafkaLog(ctx, log.New(io.Discard, "", 0))

	if notes := c.Result().Notes; len(notes) != 1 || !strings.HasPrefix(notes[0], "The Kafka log was not read at the start of the chain") {
		t.Errorf("the notes are %q, want one on the start", notes)
	}
	if growth := c.Measured(profile.Profile{}, measure.Window{}, 0).KafkaLog; growth != nil {
		t.Errorf("the run reports the Kafka log changed by %+v, want no change without readings", *growth)
	}
}
