package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	dto "github.com/prometheus/client_model/go"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/money"
)

// settlement-service in a run (RM-0009). It settles the bets of the run by
// the results of its feed: the harness starts it once wallet-service runs,
// samples it with the chain, voids some bets through BFF as a member of
// staff, and at the end, once the feed has stopped and every market is
// closed, checks every bet of the run in the database against the latest
// version of its result it read from feed.results itself.

const (
	settlementProcess = "settlement-service"
	// settlementStartTimeout is how long settlement-service may take to
	// answer its first /healthz.
	settlementStartTimeout = 15 * time.Second
	// resultsTopic is where feed-simulator writes the results of the
	// markets, with their versions (MEC-KAFKA).
	resultsTopic = "feed.results"
	// settledWait is how long every bet has to reach the latest version of
	// its result, or its void, once the markets have closed.
	settledWait = 30 * time.Second
	// settledEvery is how often the bets are read while that is waited for.
	settledEvery = time.Second
)

// The consumer groups of the settlement: the two of settlement-service and
// the one of wallet-service that applies what it writes.
const (
	settlementResultsGroup = "settlement-results"
	settlementBetsGroup    = "settlement-bets"
	walletSettlementGroup  = "wallet-settlement"
)

// settlementPool is the name the pool of settlement-service is judged under,
// beside the pools of wallet-service: both label a pool "settlement".
const settlementPool = "settlement-service"

// The connection strings of the settlement, to the harness from make: the
// one of settlement-service, which only it is given, and the third of
// wallet-service, the alias of the handlers of settlement.events.
const (
	settlementDSNVariable       = "SETTLEMENT_POSTGRES_DSN"
	walletSettlementDSNVariable = "WALLET_SETTLEMENT_POSTGRES_DSN"
)

// startSettlement starts settlement-service and waits for its /healthz. On
// an error nothing of it is left running.
func startSettlement(ctx context.Context, cfg config, client *http.Client, logPath string, logger *log.Logger) (*child, string, error) {
	adminURL, err := localURL(cfg.SettlementAddr)
	if err != nil {
		return nil, "", err
	}
	if answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, "", fmt.Errorf("something already answers at %s: stop the %s running there", adminURL, settlementProcess)
	}
	started, err := startChild(logPath, stopGrace, settlementEnv(cfg), cfg.SettlementPath)
	if err != nil {
		return nil, "", err
	}
	if err := waitReady(ctx, client, started, settlementProcess, adminURL+"/healthz", settlementStartTimeout); err != nil {
		started.halt()
		return nil, "", fmt.Errorf("%w; its log is %s", err, logPath)
	}
	logger.Printf("settlement-service is up on %s, its log is %s", cfg.SettlementAddr, logPath)
	return started, adminURL + "/metrics", nil
}

// settlementEnv is the environment of settlement-service: that of the
// harness without any secret but its own connection string, and with its
// own variables set.
func settlementEnv(cfg config) []string {
	return append(withoutVariables(os.Environ(), secretVariables...),
		"SETTLEMENT_ADMIN_ADDR="+cfg.SettlementAddr,
		"SETTLEMENT_KAFKA_BROKERS="+cfg.KafkaBroker,
		"SETTLEMENT_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		settlementDSNVariable+"="+cfg.SettlementDSN,
	)
}

// settlementScraped is what one reading of the /metrics of
// settlement-service says.
type settlementScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	Goroutines     float64
	WatchdogStalls float64
	// OutboxAge is outbox_oldest_age_seconds of its relay.
	OutboxAge float64
	// ConsumerLag and DeadLetters are by consumer group: the results and
	// the bets.
	ConsumerLag map[string]float64
	DeadLetters map[string]float64
	// The one pool of the service: in use and its size.
	PoolAcquired float64
	PoolMax      float64
}

// scrapeSettlement reads the state of settlement-service from its /metrics.
func scrapeSettlement(ctx context.Context, client *http.Client, metricsURL string) (settlementScraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return settlementScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseSettlementMetrics(response.Body)
}

// parseSettlementMetrics takes what the harness follows of
// settlement-service out of a response in the Prometheus text format. Every
// gauge must be there, as with the other services.
func parseSettlementMetrics(body io.Reader) (settlementScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return settlementScraped{}, err
	}
	var state settlementScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"outbox_oldest_age_seconds", &state.OutboxAge},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return settlementScraped{}, err
		}
	}
	if state.PoolAcquired, err = labeledGauge(families, "db_pool_acquired_connections", "pool", "settlement"); err != nil {
		return settlementScraped{}, err
	}
	if state.PoolMax, err = labeledGauge(families, "db_pool_max_connections", "pool", "settlement"); err != nil {
		return settlementScraped{}, err
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	state.ConsumerLag = lagByGroup(families["kafka_consumer_lag"])
	state.DeadLetters = byGroup(families[deadLettersMetric])
	return state, nil
}

// lagByGroup adds up the series of kafka_consumer_lag by their label group:
// the partitions of one group together.
func lagByGroup(family *dto.MetricFamily) map[string]float64 {
	groups := map[string]float64{}
	for _, metric := range family.GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == "group" {
				groups[pair.GetValue()] += metric.GetGauge().GetValue()
			}
		}
	}
	return groups
}

// resultRecord is one ResultReported the harness read from feed.results:
// a version of the result of a market, with the outcome of every selection.
type resultRecord struct {
	At       time.Time
	Market   string
	Version  int64
	Outcomes map[string]commonv1.Outcome
}

// appliedRecord is one BetSettlementApplied the harness read from
// bet.events: a version of a result applied to a bet.
type appliedRecord struct {
	At            time.Time
	Bet           string
	ResultVersion int64
	// Manual marks a settlement by hand, which carries the version of the
	// last result applied before it.
	Manual bool
}

// betRow is a bet of the run as the database has it at the end: its status,
// the result applied to it, and what the operations of the ledger of the bet
// but its hold moved on the cash and the debt of its player.
type betRow struct {
	Status        string
	Settled       bool
	ResultVersion int64
	Payout        string
	Moved         string
	// Manual is the latch of a settlement by hand, Outcome the outcome the
	// bet keeps.
	Manual  bool
	Outcome string
}

// readBetRows reads the bets of the brand of the run, through the alias of
// PgBouncer kept for the harness.
func readBetRows(ctx context.Context, pool *pgxpool.Pool, brand uuid.UUID) (map[string]betRow, error) {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	rows, err := pool.Query(ctx, `
		SELECT b.id::text, b.status, b.settled_at IS NOT NULL,
		       coalesce(b.result_version, 0), coalesce(b.payout, 0)::text,
		       coalesce((
		         SELECT sum(e.amount)
		         FROM wallet.ledger_tx AS t
		         JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
		         JOIN wallet.accounts AS a ON a.id = e.account_id
		         WHERE t.bet_id = b.id AND t.kind <> 'hold' AND a.kind IN ('cash', 'debt')
		       ), 0)::text,
		       b.manual_settlement_at IS NOT NULL, coalesce(b.outcome, '')
		FROM bet.bets AS b
		WHERE b.brand_id = $1`, brand)
	if err != nil {
		return nil, fmt.Errorf("read the settlements of the bets of the run: %w", err)
	}
	defer rows.Close()
	read := map[string]betRow{}
	for rows.Next() {
		var id string
		var row betRow
		if err := rows.Scan(&id, &row.Status, &row.Settled, &row.ResultVersion, &row.Payout, &row.Moved, &row.Manual, &row.Outcome); err != nil {
			return nil, err
		}
		read[id] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the settlements of the bets of the run: %w", err)
	}
	return read, nil
}

// selectionResults are the versions of the result of one selection: its
// outcome by every version, the moment each version was written, and its
// latest version.
type selectionResults struct {
	outcomes map[int64]commonv1.Outcome
	at       map[int64]time.Time
	latest   int64
}

// settlementMeasured is what the settlement of the bets of a run came to.
type settlementMeasured struct {
	// Results is the versions of results read from feed.results, and
	// Corrections those of a version above 1.
	Results     int `json:"results"`
	Corrections int `json:"corrections"`
	// Settled is the bets settled and not voided at the end; Resettled the
	// bets that had more than one version of their result applied;
	// VoidedBefore and VoidedAfter the bets voided before and after their
	// settlement.
	Settled      int `json:"settled"`
	Resettled    int `json:"resettled"`
	VoidedBefore int `json:"voided_before_settlement"`
	VoidedAfter  int `json:"voided_after_settlement"`
	// ManualBefore and ManualAfter are the bets settled by hand before a
	// result of the feed was applied to them, and after.
	ManualBefore int `json:"manual_before_result"`
	ManualAfter  int `json:"manual_after_result"`
	// UnsettledEnd, MoneyMismatches and StaleApplied are the numbers of the
	// budgets of the same names.
	UnsettledEnd    int     `json:"unsettled_end"`
	MoneyMismatches int     `json:"money_mismatches"`
	StaleApplied    int     `json:"stale_applied"`
	LatencyMs       latency `json:"latency_ms"`
	FirstProblem    string  `json:"first_problem,omitempty"`
}

// measureSettlement judges the bets of the run at the end: placed are the
// bets accepted with their selection, their stake and their odds; results
// the versions of the results the harness read; rows the bets as the
// database has them; applied the BetSettlementApplied the harness read, in
// the order of their partition; manual the outcomes the bets settled by
// hand through BFF were given.
//
// A bet is unsettled at the end when it is not voided and is not settled
// by the latest version of the result of its selection, or, settled by
// hand, does not keep the latch and the outcome of the hand. The money of a
// bet is wrong when what the operations of the ledger of the bet moved on
// the cash and the debt of its player, or the payout the bet keeps, is not
// the target: the stake for a voided bet, the payout of the outcome of the
// hand for a bet settled by hand, the payout of the version applied for a
// settled one, and nothing for a bet that is neither.
func measureSettlement(placed map[string]acceptedBet, results []resultRecord, rows map[string]betRow, applied []appliedRecord, manual map[string]commonv1.Outcome) settlementMeasured {
	var m settlementMeasured
	problem := func(format string, args ...any) {
		if m.FirstProblem == "" {
			m.FirstProblem = fmt.Sprintf(format, args...)
		}
	}

	selections := map[string]*selectionResults{}
	for _, r := range results {
		m.Results++
		if r.Version > 1 {
			m.Corrections++
		}
		for selection, o := range r.Outcomes {
			v := selections[selection]
			if v == nil {
				v = &selectionResults{outcomes: map[int64]commonv1.Outcome{}, at: map[int64]time.Time{}}
				selections[selection] = v
			}
			v.outcomes[r.Version] = o
			if _, seen := v.at[r.Version]; !seen {
				v.at[r.Version] = r.At
			}
			v.latest = max(v.latest, r.Version)
		}
	}

	for _, id := range slices.Sorted(maps.Keys(placed)) {
		bet := placed[id]
		row, found := rows[id]
		if !found {
			m.UnsettledEnd++
			problem("the bet %s is not in the database", id)
			continue
		}
		result := selections[bet.selection]
		voided := row.Status == "voided"
		if outcome, byHand := manual[id]; byHand {
			m.measureManual(id, bet, row, outcome, problem)
			continue
		}
		switch {
		case voided && row.Settled:
			m.VoidedAfter++
		case voided:
			m.VoidedBefore++
		case result == nil:
			m.UnsettledEnd++
			problem("no result of the selection %s of the bet %s was read from %s", bet.selection, id, resultsTopic)
		case !row.Settled || row.ResultVersion != result.latest:
			m.UnsettledEnd++
			problem("the bet %s is %s by version %d of its result, the latest is %d", id, row.Status, row.ResultVersion, result.latest)
		default:
			m.Settled++
		}

		target := "0"
		switch {
		case voided:
			target = bet.stake
		case row.Settled:
			payout, err := settledPayout(result, row.ResultVersion, bet)
			if err != nil {
				m.MoneyMismatches++
				problem("the bet %s: %v", id, err)
				continue
			}
			if !sameAmount(row.Payout, payout.String()) {
				m.MoneyMismatches++
				problem("the bet %s keeps the payout %s, version %d of its result pays %s", id, row.Payout, row.ResultVersion, payout)
				continue
			}
			target = payout.String()
		}
		if !sameAmount(row.Moved, target) {
			m.MoneyMismatches++
			problem("the ledger moved %s on the cash and the debt for the bet %s (%s), want %s", row.Moved, id, row.Status, target)
		}
	}

	// The versions applied to a bet only grow: they come by its player, one
	// partition, in the order wallet-service applied them.
	last := map[string]int64{}
	count := map[string]int{}
	var latencies []time.Duration
	for _, a := range applied {
		bet, ours := placed[a.Bet]
		// A settlement by hand applies no result: it carries the version
		// of the last one, and the order of the versions is not its own.
		if !ours || a.Manual {
			continue
		}
		if previous, seen := last[a.Bet]; seen && a.ResultVersion <= previous {
			m.StaleApplied++
			problem("version %d of the result was applied to the bet %s after version %d", a.ResultVersion, a.Bet, previous)
		}
		last[a.Bet] = max(last[a.Bet], a.ResultVersion)
		count[a.Bet]++
		if result := selections[bet.selection]; result != nil {
			if written, found := result.at[a.ResultVersion]; found {
				latencies = append(latencies, max(a.At.Sub(written), 0))
			}
		}
	}
	for _, n := range count {
		if n > 1 {
			m.Resettled++
		}
	}
	m.LatencyMs = percentiles(latencies)
	return m
}

// measureManual judges a bet settled by hand through BFF with the outcome:
// it keeps the latch, the outcome and its payout, whatever result came
// after, and the ledger moved that payout for it on the cash and the debt
// of its player.
func (m *settlementMeasured) measureManual(id string, bet acceptedBet, row betRow, outcome commonv1.Outcome, problem func(string, ...any)) {
	want := strings.ToLower(strings.TrimPrefix(outcome.String(), "OUTCOME_"))
	if !row.Manual || !row.Settled || row.Status != "settled" || row.Outcome != want {
		m.UnsettledEnd++
		problem("the bet %s, settled by hand %s, is %s with the outcome %q, by hand %t", id, want, row.Status, row.Outcome, row.Manual)
		return
	}
	if row.ResultVersion == 0 {
		m.ManualBefore++
	} else {
		m.ManualAfter++
	}
	payout, err := payoutOf(outcome, bet.stake, bet.odds)
	if err != nil {
		m.MoneyMismatches++
		problem("the bet %s: %v", id, err)
		return
	}
	if !sameAmount(row.Payout, payout.String()) || !sameAmount(row.Moved, payout.String()) {
		m.MoneyMismatches++
		problem("the bet %s, settled by hand %s, keeps the payout %s and the ledger moved %s, want %s", id, want, row.Payout, row.Moved, payout)
	}
}

// settledPayout is what the bet pays by the version of its result.
func settledPayout(result *selectionResults, version int64, bet acceptedBet) (money.Amount, error) {
	if result == nil {
		return money.Amount{}, fmt.Errorf("settled by version %d of a result the harness did not read", version)
	}
	outcome, known := result.outcomes[version]
	if !known {
		return money.Amount{}, fmt.Errorf("settled by version %d of its result, which the harness did not read", version)
	}
	return payoutOf(outcome, bet.stake, bet.odds)
}

// payoutOf is what a bet pays in all under an outcome (DEC-100136): the
// stake times the odds for a win, the digits past the 18th dropped; nothing
// for a loss; the stake for a void.
func payoutOf(outcome commonv1.Outcome, stake, odds string) (money.Amount, error) {
	s, err := money.Parse(stake)
	if err != nil {
		return money.Amount{}, err
	}
	switch outcome {
	case commonv1.Outcome_OUTCOME_WIN:
		o, err := money.Parse(odds)
		if err != nil {
			return money.Amount{}, err
		}
		return s.MulTrunc(o)
	case commonv1.Outcome_OUTCOME_LOSE:
		return money.Amount{}, nil
	case commonv1.Outcome_OUTCOME_VOID:
		return s, nil
	default:
		return money.Amount{}, fmt.Errorf("the outcome %s", outcome)
	}
}

// sameAmount reports whether two decimal strings are one amount: "25" and
// "25.000000000000000000" are.
func sameAmount(a, b string) bool {
	x, err := money.Parse(a)
	if err != nil {
		return false
	}
	y, err := money.Parse(b)
	if err != nil {
		return false
	}
	return x.Cmp(y) == 0
}

// failures are the reasons the settlement fails a run beyond its budgets: a
// rule of the settlement the run never reached.
func (m settlementMeasured) failures() []string {
	var failures []string
	for _, reached := range []struct {
		count int
		what  string
	}{
		{m.Resettled, "no bet was settled again by a later version of its result: the run did not reach a resettlement"},
		{m.VoidedBefore, "no bet was voided before its settlement: the run did not reach a release"},
		{m.VoidedAfter, "no bet was voided after its settlement: the run did not reach the operation void"},
		{m.ManualBefore, "no bet was settled by hand before its result: the run did not reach a first settlement by hand"},
		{m.ManualAfter, "no bet was settled by hand after its result: the run did not reach a resettlement by hand"},
	} {
		if reached.count == 0 {
			failures = append(failures, reached.what)
		}
	}
	return failures
}

// The voids of a run: of every voidEvery bets accepted, one is voided by a
// member of staff with the role finance as soon as it is accepted, before
// its result comes, and another once its settlement is applied. The run then
// has releases of a hold and operations void of the ledger both, in a share
// of the bets every profile reaches with its first few hundred bets. Two
// more of every voidEvery are settled by hand by the same member of staff
// (DEC-100168), the same way: one as soon as it is accepted, a first
// settlement by hand whose result of the feed is skipped when it comes, and
// one once its settlement is applied, a resettlement by hand.
const (
	voidEvery = 100
	// voidBefore and voidAfter are the places in voidEvery of the two.
	voidBefore = voidEvery / 2
	voidAfter  = 0
	// manualBefore and manualAfter are the places of the settlements by
	// hand.
	manualBefore = voidEvery / 4
	manualAfter  = 3 * voidEvery / 4
	// voidTick is how often the voids look for new bets and for the
	// settlements of the bets they wait for.
	voidTick = 500 * time.Millisecond
)

// voids voids bets of the run through BFF while the run lasts.
type voids struct {
	api    walletv1.WalletServiceClient
	brand  string
	tally  *betTally
	events *eventWatch

	// counted is how many accepted bets the voids have looked at; waiting
	// are the bets to void once their settlement is applied, and
	// waitingManual those to settle by hand then.
	counted       int
	waiting       []string
	waitingManual []string

	mu         sync.Mutex
	made       int
	errors     int
	firstError string
	// manual has the outcome of every bet settled by hand, once BFF
	// answered 200.
	manual map[string]commonv1.Outcome
}

// manualOutcomes are the outcomes the settlements by hand take in turn.
var manualOutcomes = []commonv1.Outcome{commonv1.Outcome_OUTCOME_WIN, commonv1.Outcome_OUTCOME_LOSE, commonv1.Outcome_OUTCOME_VOID}

// run voids until ctx is cancelled.
func (v *voids) run(ctx context.Context) {
	ticker := time.NewTicker(voidTick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		for _, betID := range v.tally.acceptedSince(v.counted) {
			v.counted++
			switch v.counted % voidEvery {
			case voidBefore:
				v.void(ctx, betID)
			case voidAfter:
				v.waiting = append(v.waiting, betID)
			case manualBefore:
				v.settle(ctx, betID)
			case manualAfter:
				v.waitingManual = append(v.waitingManual, betID)
			}
		}
		v.waiting = slices.DeleteFunc(v.waiting, func(betID string) bool {
			if !v.events.isSettled(betID) {
				return false
			}
			v.void(ctx, betID)
			return true
		})
		v.waitingManual = slices.DeleteFunc(v.waitingManual, func(betID string) bool {
			if !v.events.isSettled(betID) {
				return false
			}
			v.settle(ctx, betID)
			return true
		})
	}
}

// settle settles one bet by hand within hangAfter with the next outcome of
// manualOutcomes, and counts what it got.
func (v *voids) settle(ctx context.Context, betID string) {
	v.mu.Lock()
	outcome := manualOutcomes[len(v.manual)%len(manualOutcomes)]
	v.mu.Unlock()
	callCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	_, err := v.api.SettleBetManually(callCtx, &walletv1.SettleBetManuallyRequest{BrandId: v.brand, BetId: betID, Outcome: outcome})
	if ctx.Err() != nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err != nil {
		v.errors++
		if v.firstError == "" {
			v.firstError = fmt.Sprintf("SettleBetManually %s: %v", betID, err)
		}
		return
	}
	if v.manual == nil {
		v.manual = map[string]commonv1.Outcome{}
	}
	v.manual[betID] = outcome
	v.made++
}

// settledByHand returns the bets settled by hand so far, with their
// outcomes.
func (v *voids) settledByHand() map[string]commonv1.Outcome {
	v.mu.Lock()
	defer v.mu.Unlock()
	return maps.Clone(v.manual)
}

// void voids one bet within hangAfter and counts what it got.
func (v *voids) void(ctx context.Context, betID string) {
	callCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	_, err := v.api.VoidBet(callCtx, &walletv1.VoidBetRequest{BrandId: v.brand, BetId: betID})
	if ctx.Err() != nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err != nil {
		v.errors++
		if v.firstError == "" {
			v.firstError = fmt.Sprintf("VoidBet %s: %v", betID, err)
		}
		return
	}
	v.made++
}

// failures are the voids that failed.
func (v *voids) failures() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.errors == 0 {
		return nil
	}
	return []string{fmt.Sprintf("%d of %d voids and settlements by hand through BFF failed, the first: %s", v.errors, v.errors+v.made, v.firstError)}
}

// judgeSettlement waits, settledWait at most, until every bet of the run is
// settled by the latest version of its result or voided, with its money;
// then it stops the voids and reads the bets once more. results reads what
// the harness has of feed.results.
func (b *betRun) judgeSettlement(ctx context.Context, results func() []resultRecord) (settlementMeasured, error) {
	placed := b.load.tally.acceptedByPlayers()
	deadline := time.Now().Add(settledWait)
	for {
		rows, err := readBetRows(ctx, b.pool, b.load.brand)
		if err == nil {
			m := measureSettlement(placed, results(), rows, b.events.appliedSoFar(), b.voids.settledByHand())
			if m.UnsettledEnd == 0 && m.MoneyMismatches == 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			break
		}
		if !sleep(ctx, settledEvery) {
			return settlementMeasured{}, errInterrupted
		}
	}
	b.stopVoiding()
	rows, err := readBetRows(ctx, b.pool, b.load.brand)
	if err != nil {
		return settlementMeasured{}, err
	}
	return measureSettlement(placed, results(), rows, b.events.appliedSoFar(), b.voids.settledByHand()), nil
}
