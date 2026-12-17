package wallet

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// No call waits for ever for a connection: with every server connection of
// the requests' pool held, a call whose caller set no deadline ends with
// DEADLINE_EXCEEDED once the default deadline is over.
func TestOpen_defaultDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := theStand.NewDatabase(ctx, t)
	database, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	bouncer := theStand.NewStandPgBouncer(ctx, t, database.Database)
	topics := newTopics(t)
	newMarket().open(t, topics)
	const defaultTimeout = 300 * time.Millisecond
	service := startService(t, Config{
		TracesEndpoint:        "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:       10 * time.Second,
		PostgresDSN:           bouncer.DSN("wallet"),
		WorkerPostgresDSN:     bouncer.DSN("wallet_worker"),
		SettlementPostgresDSN: bouncer.DSN("wallet_settlement"),
		GRPCDefaultTimeout:    defaultTimeout,
		topics:                topics,
	})
	wallet, health := clients(t, service)
	standtest.Eventually(t, 30*time.Second, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })

	// The ten server connections of the alias wallet, held.
	var holders []*pgx.Conn
	defer func() {
		for _, holder := range holders {
			_ = holder.Close(context.Background())
		}
	}()
	for range 10 {
		holder, err := pgx.Connect(ctx, bouncer.DSN("wallet"))
		if err == nil {
			_, err = holder.Exec(ctx, "BEGIN")
		}
		if err == nil {
			_, err = holder.Exec(ctx, "SELECT 1")
		}
		if err != nil {
			t.Fatalf("hold a server connection of wallet: %v", err)
		}
		holders = append(holders, holder)
	}

	m := newMarket()
	started := time.Now()
	_, err = wallet.GetBalance(context.Background(), &walletv1.GetBalanceRequest{BrandId: m.brand.String(), PlayerId: m.player.String(), Currency: "USD"})
	took := time.Since(started)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("GetBalance with the pool held = %v, want DEADLINE_EXCEEDED", err)
	}
	// The driver lets go of a query it cancelled within a second or so.
	if took < defaultTimeout || took > 3*time.Second {
		t.Errorf("GetBalance ended after %s, want it after the default deadline of %s and soon after", took, defaultTimeout)
	}
	t.Logf("GetBalance ended after %s with %v", took, err)
}

// Every call is a server span of wallet-service, in its caller's trace when
// the caller sent one.
func TestServe_callerTrace(t *testing.T) {
	collector := newFakeCollector(t)
	topics := newTopics(t)
	newMarket().open(t, topics)
	service := startService(t, Config{
		TracesEndpoint:  collector.endpoint(),
		ShutdownTimeout: 10 * time.Second,
		topics:          topics,
	})
	wallet, health := clients(t, service)
	standtest.Eventually(t, 30*time.Second, "the service serving", func() bool { return servingStatus(t, health) == healthpb.HealthCheckResponse_SERVING })

	const callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	m := newMarket()
	ctx := metadata.AppendToOutgoingContext(context.Background(), "traceparent", "00-"+callerTrace+"-00f067aa0ba902b7-01")
	if _, err := wallet.GetBalance(ctx, &walletv1.GetBalanceRequest{BrandId: m.brand.String(), PlayerId: m.player.String()}); err != nil {
		t.Fatal(err)
	}
	// A call that fails is a span too.
	if _, err := wallet.GetBet(context.Background(), &walletv1.GetBetRequest{BrandId: m.brand.String(), BetId: "no bet"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetBet = %v, want INVALID_ARGUMENT", err)
	}
	if _, err := service.stop(t); err != nil {
		t.Fatal(err)
	}
	spans := collector.spanNames(t)
	for _, want := range []string{"/pocketbook.wallet.v1.WalletService/GetBalance", "/pocketbook.wallet.v1.WalletService/GetBet"} {
		if !slices.Contains(spans, want) {
			t.Errorf("the Collector received spans %v, want one %s", spans, want)
		}
	}
	if traces := collector.traceIDsOf("/pocketbook.wallet.v1.WalletService/GetBalance"); !slices.Equal(traces, []string{callerTrace}) {
		t.Errorf("the span of GetBalance is in traces %v, want the trace of its caller %s", traces, callerTrace)
	}
	if traces := collector.traceIDsOf("/pocketbook.wallet.v1.WalletService/GetBet"); len(traces) != 1 || traces[0] == callerTrace {
		t.Errorf("the span of GetBet is in traces %v, want one trace of its own", traces)
	}
}
