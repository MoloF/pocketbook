package player

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// heapProfileEnv names a directory the memory test writes the heap profile
// of every round to, for `go tool pprof`; unset, it writes none.
const heapProfileEnv = "PLAYER_HEAP_PROFILE_DIR"

// T-0015, round 2: the service keeps nothing in memory per call. The whole
// service — the gRPC server with its interceptor, the pool, the relay and
// its producer — serves rounds of the calls of the soak: registrations,
// the KYC, limits, reads and erasures. After a warm-up round, the live heap
// after a collection must not grow with the rounds: a leak of a few hundred
// bytes a call would add megabytes over them.
func TestTheServiceKeepsNoMemoryPerCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	cfg := Config{
		AdminAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0",
		TracesEndpoint:  "http://127.0.0.1:1/v1/traces",
		ShutdownTimeout: 10 * time.Second,
		PostgresDSN:     theStand.NewDatabase(ctx, t), PostgresPoolMaxConns: 5, MaxInFlight: 2,
		KafkaBrokers:       theStand.KafkaBrokers(t),
		GRPCDefaultTimeout: 5 * time.Second, GRPCMaxConcurrentStreams: 64, GRPCMaxMessageBytes: 16384,
		Currencies: []string{"USD"},
		MasterKey:  strings.Repeat("m", 32), BlindIndexKey: strings.Repeat("i", 32),
		topic: theStand.NewTopic(ctx, t, 3),
	}
	var listenConfig net.ListenConfig
	admin, err := listenConfig.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		t.Fatal(err)
	}
	api, err := listenConfig.Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(runCtx, cfg, admin, api) }()
	defer func() {
		stop()
		if err := <-served; err != nil {
			t.Errorf("the service stopped with: %v", err)
		}
	}()
	conn, err := grpc.NewClient(api.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := playerv1.NewPlayerServiceClient(conn)
	brand := uuid.Must(uuid.NewV7()).String()

	// One round: 200 players, each registered with the KYC, two limits and
	// two reads; one in ten erased.
	round := func() {
		t.Helper()
		for i := range 200 {
			player := uuid.Must(uuid.NewV7()).String()
			calls := []func() error{
				func() error {
					_, err := client.Register(ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: player, FullName: "Memory " + player, Email: player + "@example.test", Currency: "USD"})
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
	// The live heap: what a collection leaves, after the relay has had the
	// time to send what the round wrote.
	liveHeap := func(name string) uint64 {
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

	round()
	warm := liveHeap("warm")
	const rounds = 5
	var last uint64
	for r := range rounds {
		round()
		last = liveHeap("round-" + string(rune('1'+r)))
		t.Logf("after round %d: live heap %.2f MiB (warm %.2f MiB)", r+1, float64(last)/(1<<20), float64(warm)/(1<<20))
	}
	// 5 rounds are 6200 calls: a leak of 100 bytes a call is 0.6 MiB.
	const allowed = 1 << 20
	if last > warm+allowed {
		t.Fatalf("the live heap grew from %.2f MiB to %.2f MiB over %d rounds of calls", float64(warm)/(1<<20), float64(last)/(1<<20), rounds)
	}
}
