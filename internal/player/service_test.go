package player

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/grpcapi"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// The whole service on a database and a topic of the test: the gRPC API
// with its health and its message limit, the relay that carries
// PlayerUpdated to Kafka with its type's header and no personal data, the
// metrics of its pool and its outbox, and a clean stop.
func TestServe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	cfg := testConfig(ctx, t)
	service := serveForTest(ctx, t, cfg)

	brand, player := newID(), newID()
	name, email := marker("name"), marker("email")+"@example.test"
	if _, err := service.client.Register(ctx, &playerv1.RegisterRequest{IdempotencyKey: newID(), BrandId: brand, PlayerId: player, FullName: name, Email: email, Currency: "USD"}); err != nil {
		t.Fatal(err)
	}
	_, err := service.client.Register(ctx, &playerv1.RegisterRequest{IdempotencyKey: newID(), BrandId: brand, PlayerId: newID(), FullName: strings.Repeat("x", 17<<10), Email: "a@b.test", Currency: "USD"})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("a request of 17 KiB = %v, want RESOURCE_EXHAUSTED", err)
	}

	records := readUntil(ctx, t, cfg.topic, func(records []*kgo.Record) bool { return len(records) >= 1 })
	record := records[0]
	if string(record.Key) != player || header(record, kafkax.HeaderEventType) != "pocketbook.player.v1.PlayerUpdated" {
		t.Fatalf("the record has the key %s and the type %q", record.Key, header(record, kafkax.HeaderEventType))
	}
	event := &playerv1.PlayerUpdated{}
	if err := proto.Unmarshal(record.Value, event); err != nil {
		t.Fatal(err)
	}
	if event.GetPlayerId() != player || event.GetEnvelope().GetBrandId() != brand || event.GetEnvelope().GetEntityVersion() != 1 ||
		event.GetStatus() != playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE || event.GetCurrency() != "USD" {
		t.Fatalf("the event is %v", event)
	}
	noForms(t, "the record", record.Value, name, email)

	metrics := scrape(ctx, t, service.admin)
	for _, line := range []string{
		`db_pool_max_connections{pool="player"} 5`,
		`db_pool_acquire_wait_seconds_total{pool="player"}`,
		"outbox_oldest_age_seconds",
		"watchdog_stalls_total",
	} {
		if !strings.Contains(metrics, line) {
			t.Errorf("/metrics has no %s", line)
		}
	}
}

// scrape reads /metrics at the admin address.
func scrape(ctx context.Context, t *testing.T, admin string) string {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+admin+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// readUntil reads the topic from its start until done says it has seen
// enough, or fails the test after a deadline.
func readUntil(ctx context.Context, t *testing.T, topic string, done func(records []*kgo.Record) bool) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var records []*kgo.Record
	for !done(records) {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%s: %d records read before the deadline, not what the test waits for", topic, len(records))
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

func header(r *kgo.Record, name string) string {
	for _, h := range r.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}

// heapProfileEnv names a directory the memory test writes every round's
// heap profile to, for `go tool pprof`; unset, it writes none.
const heapProfileEnv = "PLAYER_HEAP_PROFILE_DIR"

// The service keeps nothing in memory per call. The whole service, the gRPC
// server with its interceptor, the pool, the relay and its producer, serves
// rounds of the soak's calls: registrations, the KYC, limits, reads and
// erasures. After a warm-up round, the live heap after a collection must
// not grow with the rounds: a leak of a few hundred bytes a call would add
// megabytes over them.
func TestServe_noMemoryPerCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	client := serveForTest(ctx, t, testConfig(ctx, t)).client
	brand := newID()

	soakRound(ctx, t, client, brand)
	warm := liveHeap(t, "warm")
	const rounds = 5
	var last uint64
	for r := range rounds {
		soakRound(ctx, t, client, brand)
		last = liveHeap(t, "round-"+string(rune('1'+r)))
		t.Logf("after round %d: live heap %.2f MiB (warm %.2f MiB)", r+1, float64(last)/(1<<20), float64(warm)/(1<<20))
	}
	// 5 rounds are 6200 calls: a leak of 100 bytes a call is 0.6 MiB.
	const allowed = 1 << 20
	if last > warm+allowed {
		t.Fatalf("the live heap grew from %.2f MiB to %.2f MiB over %d rounds of calls", float64(warm)/(1<<20), float64(last)/(1<<20), rounds)
	}
}

// soakRound is one round of the memory test: 200 players, each registered
// with the KYC, two limits and two reads; one in ten erased.
func soakRound(ctx context.Context, t *testing.T, client playerv1.PlayerServiceClient, brand string) {
	t.Helper()
	for i := range 200 {
		player := newID()
		calls := []func() error{
			func() error {
				_, err := client.Register(ctx, &playerv1.RegisterRequest{IdempotencyKey: newID(), BrandId: brand, PlayerId: player, FullName: "Memory " + player, Email: player + "@example.test", Currency: "USD"})
				return err
			},
			func() error {
				_, err := client.SubmitKyc(ctx, &playerv1.SubmitKycRequest{BrandId: brand, PlayerId: player, DocumentNumber: "D" + player[:8]})
				return err
			},
			func() error {
				_, err := client.SetLimits(ctx, &playerv1.SetLimitsRequest{BrandId: brand, PlayerId: player, Limits: &playerv1.Limits{DailyStake: "150"}})
				return err
			},
			func() error {
				_, err := client.GetProfile(ctx, &playerv1.GetProfileRequest{BrandId: brand, PlayerId: player})
				return err
			},
			func() error {
				_, err := client.SetLimits(ctx, &playerv1.SetLimitsRequest{BrandId: brand, PlayerId: player, Limits: &playerv1.Limits{}})
				return err
			},
			func() error {
				_, err := client.GetProfile(ctx, &playerv1.GetProfileRequest{BrandId: brand, PlayerId: player})
				return err
			},
		}
		if i%10 == 0 {
			calls = append(calls, func() error {
				_, err := client.Erase(ctx, &playerv1.EraseRequest{BrandId: brand, PlayerId: player})
				return err
			})
		}
		for _, call := range calls {
			if err := call(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// liveHeap is what a collection leaves, after the relay has had the time to
// send what the round wrote; it writes the heap profile under name when
// heapProfileEnv names a directory.
func liveHeap(t *testing.T, name string) uint64 {
	t.Helper()
	time.Sleep(2 * time.Second)
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	if dir := os.Getenv(heapProfileEnv); dir != "" {
		file, err := os.Create(filepath.Join(dir, "heap-"+name+".pprof"))
		if err != nil {
			t.Fatal(err)
		}
		if err := pprof.WriteHeapProfile(file); err != nil {
			t.Fatal(err)
		}
		_ = file.Close()
	}
	return stats.HeapAlloc
}

// PLAYER_SIGNUP_TTL is the time to live of an unfinished registration in the
// running service. While it lasts another key gets EMAIL_TAKEN; once the
// database's clock has passed it, another key takes the email and the
// registration that held it is erased. The test waits on the database's
// clock, which judges the time to live, not on a sleep of its own.
func TestServe_signupTTL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	const ttl = 2 * time.Second
	cfg := testConfig(ctx, t)
	cfg.SignupTTL = ttl
	client := serveForTest(ctx, t, cfg).client

	brand, email := newID(), marker("email")+"@example.test"
	register := func(name string) (*playerv1.RegisterResponse, error) {
		return client.Register(ctx, &playerv1.RegisterRequest{
			IdempotencyKey: newID(), BrandId: brand, PlayerId: newID(), FullName: name, Email: email, Currency: "USD",
		})
	}
	held, err := register("Held")
	if err != nil {
		t.Fatal(err)
	}
	heldID := held.GetProfile().GetPlayerId()
	if _, err := register("Too Early"); reasonOf(err) != grpcapi.ReasonEmailTaken {
		t.Fatalf("another key within PLAYER_SIGNUP_TTL of %s: %v, want EMAIL_TAKEN", ttl, err)
	}
	waitForExpiry(ctx, t, cfg.PostgresDSN, heldID, ttl)

	taken, err := register("After The TTL")
	if err != nil {
		t.Fatalf("another key once PLAYER_SIGNUP_TTL of %s has passed: %v, want the email", ttl, err)
	}
	if taken.GetProfile().GetPlayerId() == heldID {
		t.Fatalf("the sign-up after the time to live answered the expired registration %s, want a new player", heldID)
	}
	if _, err := client.GetProfile(ctx, &playerv1.GetProfileRequest{BrandId: brand, PlayerId: heldID}); status.Code(err) != codes.NotFound {
		t.Fatalf("the expired registration after another key took its email: %v, want it erased", err)
	}
}

// waitForExpiry waits until the player's registration is older than ttl by
// the database's clock.
func waitForExpiry(ctx context.Context, t *testing.T, dsn, playerID string, ttl time.Duration) {
	t.Helper()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var expired bool
		if err := pool.QueryRow(ctx, `SELECT created_at < now() - make_interval(secs => $2) FROM player.players WHERE player_id = $1`,
			playerID, ttl.Seconds()).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		if expired {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the registration is not older than %s by the clock of the database 30 s after it was made", ttl)
		}
	}
}

// reasonOf is the reason of the error's ErrorInfo, empty without one.
func reasonOf(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(interface{ GetReason() string }); ok {
			return info.GetReason()
		}
	}
	return ""
}
