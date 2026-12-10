package main

import (
	"context"
	"errors"
	"io"
	"log"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// soakJourney writes what five minutes at 100 events per second come to,
// 30000 events in the order the writers of the harness hand them out, and
// returns the places of the events in that order.
func soakJourney(t *testing.T) (*journey, []place) {
	t.Helper()
	j := newJourney()
	written := make([]place, 0, 30000)
	for handed := range 30000 {
		key := keyOf(handed)
		written = append(written, place{key: key, number: j.write(t, key)})
	}
	return j, written
}

// healthyPipeline is the result of a pipeline that is well after such a
// run: every event processed once, 60 ms after it was written, and the four
// batches the relay was told to send again dropped by the inbox, ten events
// each.
func healthyPipeline(t *testing.T) pipelineResult {
	t.Helper()
	j, written := soakJourney(t)
	for _, p := range written {
		j.deliver(t, p.key, p.number, true)
	}
	for _, p := range written[:40] {
		j.deliver(t, p.key, p.number, false)
	}
	result := j.tally.result()
	result.Repeated = pipelineRepeats
	return result
}

// fiveMinutesOfPipelineSamples is a sample every 5 s of a five-minute run of
// a pipeline that is well: two events wait in the outbox, the older of them
// for 60 ms, the consumer is one message behind and the watchdog is silent.
func fiveMinutesOfPipelineSamples(rssMiB, goroutines func(time.Duration) float64) []pipelineSample {
	samples := make([]pipelineSample, 0, 61)
	for at := time.Duration(0); at <= 5*time.Minute; at += 5 * time.Second {
		samples = append(samples, pipelineSample{
			At: at, RSSBytes: rssMiB(at) * bytesInMiB, Goroutines: goroutines(at),
			OutboxPending: 2, OutboxAge: 60 * time.Millisecond, ConsumerLag: 1,
		})
	}
	return samples
}

// The events of a key are written in a row, a few at a time, and then the
// next key has its turn: neighbours of a key travel through the pipeline
// together, which is where they could change places.
func TestKeysComeInSeries(t *testing.T) {
	tests := []struct {
		handed int
		want   int
	}{
		{handed: 0, want: 0},
		{handed: pipelineSeries - 1, want: 0},
		{handed: pipelineSeries, want: 1},
		{handed: 2*pipelineSeries - 1, want: 1},
		{handed: pipelineSeries*pipelineKeys - 1, want: pipelineKeys - 1},
		// Every key has had its series: the first key again.
		{handed: pipelineSeries * pipelineKeys, want: 0},
	}
	for _, tt := range tests {
		if got := keyOf(tt.handed); got != tt.want {
			t.Errorf("keyOf(%d) = %d, want %d", tt.handed, got, tt.want)
		}
	}
	if pipelineSeries < 2 {
		t.Errorf("a series is %d event long: two events of one key are then never neighbours", pipelineSeries)
	}
}

// confirming stands in for the producer of package kafkax: it confirms every
// batch, or fails it when the test says so, and counts its calls.
type confirming struct {
	fail  error
	calls int
}

func (p *confirming) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	p.calls++
	if p.fail != nil {
		return 0, p.fail
	}
	return len(messages), nil
}

// The producer of the pipeline tells the relay now and then that a batch
// failed after Kafka has taken it, so that the relay sends the batch again
// and the inbox has copies to drop.
func TestRepeatingProducer(t *testing.T) {
	batch := []kafkax.Message{{Topic: pipelineTopic, Key: "key-0"}, {Topic: pipelineTopic, Key: "key-0"}}
	ctx := context.Background()

	t.Run("a batch before the next repeat is due goes through", func(t *testing.T) {
		kafka := &confirming{}
		producer := &repeating{kafka: kafka, every: time.Hour, limit: pipelineRepeats, next: time.Now().Add(time.Hour)}
		if confirmed, err := producer.Send(ctx, batch); confirmed != 2 || err != nil {
			t.Errorf("Send = %d, %v; want 2, nil", confirmed, err)
		}
		if producer.count() != 0 {
			t.Errorf("%d batches were repeated, want none", producer.count())
		}
	})

	t.Run("a batch that is due is sent and reported as failed, once", func(t *testing.T) {
		kafka := &confirming{}
		producer := &repeating{kafka: kafka, every: time.Hour, limit: pipelineRepeats, next: time.Now()}
		confirmed, err := producer.Send(ctx, batch)
		if confirmed != 0 || !errors.Is(err, errRepeated) {
			t.Errorf("Send = %d, %v; want 0 and the error that makes the relay send again", confirmed, err)
		}
		if kafka.calls != 1 {
			t.Errorf("Kafka was given the batch %d times, want once: the batch is sent before the relay is told it failed", kafka.calls)
		}
		// The relay sends again: this time the batch goes through, and the
		// next repeat is an hour away.
		if confirmed, err := producer.Send(ctx, batch); confirmed != 2 || err != nil {
			t.Errorf("the second Send = %d, %v; want 2, nil", confirmed, err)
		}
		if producer.count() != 1 {
			t.Errorf("%d batches were repeated, want 1", producer.count())
		}
	})

	// A relay that is told "failed" pauses before it sends again, and in a
	// short run the next repeat is due by then. Were the send after a
	// repeat repeated too, the relay would never get past its head.
	t.Run("the send after a repeat goes through even when the next repeat is due", func(t *testing.T) {
		producer := &repeating{kafka: &confirming{}, every: 0, limit: pipelineRepeats, next: time.Now()}
		want := []bool{true, false, true, false}
		for call, wantRepeat := range want {
			_, err := producer.Send(ctx, batch)
			if got := errors.Is(err, errRepeated); got != wantRepeat {
				t.Errorf("send %d repeated: %v, want %v", call+1, got, wantRepeat)
			}
		}
		if producer.count() != 2 {
			t.Errorf("%d batches were repeated in four sends, want every other one", producer.count())
		}
	})

	// The last events of a run are sent one share of the run after the last
	// repeat, when a repeat is due once more: the count of a run is the
	// constant, not one more.
	t.Run("no batch is repeated beyond the limit of a run", func(t *testing.T) {
		producer := &repeating{kafka: &confirming{}, every: 0, limit: 2, next: time.Now()}
		// A repeat is due at every send: two are made, the sends after them
		// go through.
		want := []bool{true, false, true, false, false, false}
		for call, wantRepeat := range want {
			confirmed, err := producer.Send(ctx, batch)
			if got := errors.Is(err, errRepeated); got != wantRepeat {
				t.Errorf("send %d repeated: %v, want %v", call+1, got, wantRepeat)
			}
			if !wantRepeat && (confirmed != 2 || err != nil) {
				t.Errorf("send %d = %d, %v; want 2, nil", call+1, confirmed, err)
			}
		}
		if producer.count() != 2 {
			t.Errorf("%d batches were repeated, want the 2 of the limit", producer.count())
		}
	})

	t.Run("a send that failed by itself is not counted as a repeat", func(t *testing.T) {
		away := errors.New("the broker is away")
		producer := &repeating{kafka: &confirming{fail: away}, every: time.Hour, limit: pipelineRepeats, next: time.Now()}
		if confirmed, err := producer.Send(ctx, batch); confirmed != 0 || !errors.Is(err, away) {
			t.Errorf("Send = %d, %v; want 0 and the error of Kafka", confirmed, err)
		}
		if producer.count() != 0 {
			t.Errorf("%d batches were repeated, want none: nothing was sent", producer.count())
		}
	})
}

// A soak whose pipeline lost one event of thirty thousand, processed one
// twice or processed two neighbours of one key the other way round fails,
// whatever else it measured. The run goes the way a real one does: the tally
// follows the events, the result is measured and set against the budgets of
// the soak.
func TestSoakFailsOnALostARepeatedOrAReorderedEvent(t *testing.T) {
	p := soakOfFiveMinutes()

	tests := []struct {
		name string
		// deliver hands the events to the handler.
		deliver    func(t *testing.T, j *journey, written []place)
		wantFailed string
	}{
		{
			name: "every event processed once and in order",
			deliver: func(t *testing.T, j *journey, written []place) {
				for _, p := range written {
					j.deliver(t, p.key, p.number, true)
				}
			},
		},
		{
			name: "one event lost",
			deliver: func(t *testing.T, j *journey, written []place) {
				for i, p := range written {
					if i != 12345 {
						j.deliver(t, p.key, p.number, true)
					}
				}
			},
			wantFailed: "events lost",
		},
		{
			name: "one event processed twice",
			deliver: func(t *testing.T, j *journey, written []place) {
				for _, p := range written {
					j.deliver(t, p.key, p.number, true)
				}
				j.deliver(t, written[777].key, written[777].number, true)
			},
			wantFailed: "duplicate effects",
		},
		{
			// Two events the writers handed out one after the other, to the
			// same key: neighbours in one batch of the relay.
			name: "two neighbours of one key the other way round",
			deliver: func(t *testing.T, j *journey, written []place) {
				first, second := written[10001], written[10002]
				if first.key != second.key || second.number != first.number+1 {
					t.Fatalf("the events %+v and %+v are not neighbours of one key", first, second)
				}
				for i, p := range written {
					switch i {
					case 10001:
						p = second
					case 10002:
						p = first
					}
					j.deliver(t, p.key, p.number, true)
				}
			},
			wantFailed: "order violations",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			measured, err := measure(p, healthySummary(), fiveMinutesOfSamples(flat(120), flat(60)), healthyLedger())
			if err != nil {
				t.Fatalf("measure: %v", err)
			}
			j, written := soakJourney(t)
			tt.deliver(t, j, written)
			pipelineMeasured, err := measurePipeline(p, j.tally.result(), fiveMinutesOfPipelineSamples(flat(40), flat(100)))
			if err != nil {
				t.Fatalf("measurePipeline: %v", err)
			}
			measured.Pipeline = &pipelineMeasured

			checks := judge(p.Budgets, measured)
			if got := failed(checks); got != tt.wantFailed {
				t.Errorf("failed checks = %q, want %q", got, tt.wantFailed)
			}
			if allPass(checks) != (tt.wantFailed == "") {
				t.Errorf("allPass = %v with failed checks %q", allPass(checks), failed(checks))
			}
		})
	}
}

func TestMeasurePipeline(t *testing.T) {
	p := soakOfFiveMinutes()
	steady := fiveMinutesOfPipelineSamples(flat(40), flat(100))

	t.Run("the events: every one that was written, over the length of the run", func(t *testing.T) {
		result := healthyPipeline(t)
		// 27000 written, 3000 the harness could not start, 2 that failed.
		result.Verdict.Written, result.Dropped = 27000, 3000
		result.WriteErrors, result.FirstWriteError = 2, "outbox: store the event: the database is gone"
		measured, err := measurePipeline(p, result, steady)
		if err != nil {
			t.Fatalf("measurePipeline: %v", err)
		}
		if measured.Events != 27000 || !near(measured.RatePerSecond, 90) || !near(measured.RateShare, 0.9) {
			t.Errorf("%d events, %v per second, share %v; want 27000, 90 and 0.9", measured.Events, measured.RatePerSecond, measured.RateShare)
		}
		if measured.Dropped != 3000 || measured.WriteErrors != 2 || measured.FirstWriteError == "" {
			t.Errorf("dropped %d, write errors %d (%q); want 3000 and 2 with the text of the first",
				measured.Dropped, measured.WriteErrors, measured.FirstWriteError)
		}
		if measured.Repeated != pipelineRepeats || measured.Redelivered != 40 {
			t.Errorf("%d batches repeated, %d deliveries dropped by the inbox; want %d and 40", measured.Repeated, measured.Redelivered, pipelineRepeats)
		}
		if want := (latency{P50: 60, P95: 60, P99: 60, Worst: 60}); measured.LatencyMs != want {
			t.Errorf("latency = %+v, want %+v", measured.LatencyMs, want)
		}
		if got := failed(judge(p.Budgets, outcome{Pipeline: &measured})); !strings.Contains(got, "pipeline rate") {
			t.Errorf("failed checks = %q, want the rate of the pipeline among them", got)
		}
	})

	t.Run("the state of the pipeline is the worst of all the samples", func(t *testing.T) {
		samples := fiveMinutesOfPipelineSamples(flat(40), flat(100))
		// One bad sample each, the first of them in the part of the run a
		// slope leaves to the warm-up.
		samples[3].OutboxAge, samples[3].OutboxPending = 7*time.Second, 650
		samples[30].ConsumerLag = 900
		// The count of the watchdog only grows: from the stall on, every
		// sample shows it.
		for i := 50; i < len(samples); i++ {
			samples[i].WatchdogStalls = 1
		}
		measured, err := measurePipeline(p, healthyPipeline(t), samples)
		if err != nil {
			t.Fatalf("measurePipeline: %v", err)
		}
		if measured.OutboxAgeWorstS != 7 || measured.OutboxPendingPeak != 650 || measured.ConsumerLagWorst != 900 || measured.WatchdogStalls != 1 {
			t.Errorf("oldest event %v s, %v pending, lag %v, %v stalls; want 7, 650, 900 and 1",
				measured.OutboxAgeWorstS, measured.OutboxPendingPeak, measured.ConsumerLagWorst, measured.WatchdogStalls)
		}
		measuredOutcome := outcome{Pipeline: &measured}
		got := failed(judge(budgets{
			WatchdogStalls: p.Budgets.WatchdogStalls, OutboxAgeWorstS: p.Budgets.OutboxAgeWorstS, ConsumerLagWorst: p.Budgets.ConsumerLagWorst,
		}, measuredOutcome))
		if got != "watchdog stalls, outbox age worst, consumer lag worst" {
			t.Errorf("failed checks = %q, want the stall, the age of the outbox and the lag", got)
		}
	})

	growth := []struct {
		name       string
		rssMiB     func(time.Duration) float64
		goroutines func(time.Duration) float64
		wantFailed string
	}{
		{name: "a harness that is level passes", rssMiB: flat(40), goroutines: flat(100)},
		{
			name:   "memory of the harness growing by half a MiB a minute stays within the budget",
			rssMiB: growing(40, 0.5), goroutines: flat(100),
		},
		{
			// What a relay or a consumer that keeps something for every
			// event would look like.
			name:   "memory of the harness growing by 2 MiB a minute exceeds the budget of 1",
			rssMiB: growing(40, 2), goroutines: flat(100),
			wantFailed: "harness RSS slope",
		},
		{
			name:   "goroutines of the harness growing by 2 a minute exceed the budget of 1",
			rssMiB: flat(40), goroutines: growing(100, 2),
			wantFailed: "harness goroutines slope",
		},
		{
			// The writers and the workers of the ledger load are gone by the
			// sample taken after the load: one point, which the median
			// ignores.
			name:   "the goroutines that end with the load are not a slope",
			rssMiB: flat(40),
			goroutines: func(at time.Duration) float64 {
				if at == 5*time.Minute {
					return 76
				}
				return 100
			},
		},
	}
	for _, tt := range growth {
		t.Run(tt.name, func(t *testing.T) {
			measured, err := measurePipeline(p, healthyPipeline(t), fiveMinutesOfPipelineSamples(tt.rssMiB, tt.goroutines))
			if err != nil {
				t.Fatalf("measurePipeline: %v", err)
			}
			got := failed(judge(budgets{
				HarnessRSSSlopeMiBPerMin:     p.Budgets.HarnessRSSSlopeMiBPerMin,
				HarnessGoroutinesSlopePerMin: p.Budgets.HarnessGoroutinesSlopePerMin,
			}, outcome{Pipeline: &measured}))
			if got != tt.wantFailed {
				t.Errorf("failed checks = %q, want %q (harness RSS slope %v MiB/min, goroutines slope %v per minute)",
					got, tt.wantFailed, measured.HarnessRSSSlopeMiBPerMin, measured.HarnessGoroutinesSlopePerMin)
			}
		})
	}

	failures := []struct {
		name    string
		result  pipelineResult
		samples []pipelineSample
	}{
		// Like a load that sent nothing: no event, none lost.
		{name: "a pipeline that carried nothing cannot pass", result: pipelineResult{Dropped: 30000}, samples: steady},
		{name: "no samples", result: healthyPipeline(t), samples: nil},
		{name: "one sample in the judged part", result: healthyPipeline(t), samples: steady[:21]}, // 0 s ... 100 s
	}
	for _, tt := range failures {
		t.Run(tt.name, func(t *testing.T) {
			if measured, err := measurePipeline(p, tt.result, tt.samples); err == nil {
				t.Errorf("measurePipeline = %+v, want an error", measured)
			}
		})
	}
}

// The handler of the pipeline is written as the handler of a service is: it
// starts with the inbox, and a delivery of an event it has processed has no
// second effect. On a real database.
func TestPipelineHandlerHasOneEffectForARepeatedDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := openPool(ctx, newDatabase(t), 4)
	if err != nil {
		t.Fatalf("openPool: %v", err)
	}
	defer pool.Close()
	box, err := inbox.New(pipelineConsumer)
	if err != nil {
		t.Fatal(err)
	}
	line := &pipeline{pool: pool, inbox: box, started: time.Now(), events: newTally(), repeats: &repeating{}}

	// An event of this run, written and on its way.
	id, number, err := line.events.begin(0)
	if err != nil {
		t.Fatal(err)
	}
	line.events.wrote(id, 0, number, 0)
	envelope := &commonv1.Envelope{EventId: id.String(), EntityVersion: int64(number), BrandId: line.events.brand}
	for delivery := 1; delivery <= 3; delivery++ {
		if err := line.handle(ctx, envelope); err != nil {
			t.Fatalf("delivery %d: handle = %v, want nil", delivery, err)
		}
	}

	result := line.result()
	if result.Verdict.Lost != 0 || result.Verdict.Duplicates != 0 || len(result.Verdict.Latencies) != 1 {
		t.Errorf("verdict after three deliveries of one event = %+v, want one effect: nothing lost and no duplicate", result.Verdict)
	}
	if result.Redelivered != 2 {
		t.Errorf("%d deliveries were dropped as repeated, want the 2 after the first", result.Redelivered)
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inbox WHERE consumer = $1`, pipelineConsumer).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("the inbox holds %d rows of the consumer, want the 1 event", rows)
	}

	// An event of another run, left in the topic: processed through the
	// inbox like any other, and not counted for or against this run.
	foreign := &commonv1.Envelope{EventId: uuid.NewString(), EntityVersion: 1, BrandId: uuid.NewString()}
	if err := line.handle(ctx, foreign); err != nil {
		t.Fatalf("handle of an event of another run = %v, want nil", err)
	}
	// An event nobody can tell from another is not processed at all.
	if err := line.handle(ctx, &commonv1.Envelope{EventId: "bet-42"}); err == nil {
		t.Error("handle of an event whose event_id is not a UUID = nil, want an error")
	}
	after := line.result()
	if after.Verdict.Foreign != 1 || len(after.Verdict.Latencies) != 1 || after.Verdict.Duplicates != 0 || after.Redelivered != 2 {
		t.Errorf("result after the two other events = %+v, want one foreign delivery and nothing else changed", after)
	}
}

// A second of the requests with 300 events a second beside them, on a real
// database and a real Kafka, and every budget of the pipeline a run of a
// second can be judged by.
const withPipeline = `{"smoke": {"rate": 10, "pipeline_rate": 300, "duration": "1s", "budgets": {
	"errors": 0, "pipeline_lost": 0, "pipeline_duplicates": 0, "pipeline_order_violations": 0,
	"watchdog_stalls": 0, "pipeline_rate_share": 0.5, "outbox_age_worst_s": 10, "pipeline_latency_p99_ms": 10000}}}`

// The harness writes events into the outbox, its relay sends them, its
// consumer processes them through the inbox, and the run is judged by what
// arrived: every event once and in the order of its key. On the way the
// relay is told to send batches twice, and the inbox drops the copies.
func TestRunCarriesEventsThroughThePipeline(t *testing.T) {
	h := newHarness(t, "smoke", withPipeline)
	h.cfg.PostgresDSN = newDatabase(t)
	// As under `make load`: the connection string is in the environment of
	// the harness.
	t.Setenv(dsnVariable, h.cfg.PostgresDSN)
	t.Setenv(k6SummaryEnv, cleanSummary)

	passed, err := h.run(context.Background(), t)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	written := h.report(t)
	if written == nil {
		t.Fatal("no report was written")
	}
	if !passed || !written.Passed {
		t.Errorf("run passed = %v, report says %v; want a run within its budgets: failures %q, exceeded %q",
			passed, written.Passed, written.Failures, failed(written.Checks))
	}
	if written.Outcome == nil || written.Outcome.Pipeline == nil {
		t.Fatalf("the report has no outcome of the pipeline:\n%s", written.markdown)
	}

	l := written.Outcome.Pipeline
	if l.Events < 150 || l.Events > 300 {
		t.Errorf("%d events were written, want at least half of the 300 of the profile and no more than all", l.Events)
	}
	if l.Lost != 0 || l.Duplicates != 0 || l.OrderViolations != 0 || l.WriteErrors != 0 || l.Foreign != 0 {
		t.Errorf("pipeline outcome = %+v, want every event processed once and in order", *l)
	}
	// The check of duplicates has had something to check.
	if l.Repeated == 0 || l.Redelivered == 0 {
		t.Errorf("%d batches were sent twice and the inbox dropped %d deliveries, want both above zero", l.Repeated, l.Redelivered)
	}
	if l.Repeated > pipelineRepeats {
		t.Errorf("%d batches were sent twice, want no more than the %d of a run", l.Repeated, pipelineRepeats)
	}
	// Nothing went wrong between a handler and the database: every effect
	// is one the harness saw itself.
	if l.OnTrust != 0 {
		t.Errorf("%d effects were taken on the word of the inbox, want none in a run that went well", l.OnTrust)
	}
	if l.LatencyMs.P50 <= 0 || l.LatencyMs.Worst < l.LatencyMs.P50 {
		t.Errorf("latency of the pipeline = %+v, want a median above zero and a worst that is not below it", l.LatencyMs)
	}
	if len(written.Checks) != 8 {
		t.Errorf("the report has %d checks, want one for each of the 8 budgets of the profile", len(written.Checks))
	}
	if len(written.PipelineSamples) == 0 {
		t.Error("the report has no samples of the pipeline")
	}
	for _, want := range []string{"## Pipeline\n", "## Pipeline over time\n", "- Pipeline load: 300 events/s over 100 keys"} {
		if !strings.Contains(written.markdown, want) {
			t.Errorf("the Markdown report has no %q:\n%s", want, written.markdown)
		}
	}

	// What the harness counted is what the database holds: every event was
	// sent by the relay and went through the inbox, once.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := openPool(ctx, h.cfg.PostgresDSN, 2)
	if err != nil {
		t.Fatalf("openPool: %v", err)
	}
	defer pool.Close()
	var sent, pending, processed int
	err = pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM outbox_events WHERE status = 'sent' AND topic = $1),
		       (SELECT count(*) FROM outbox_events WHERE status <> 'sent'),
		       (SELECT count(*) FROM inbox WHERE consumer = $2)`,
		pipelineTopic, pipelineConsumer).Scan(&sent, &pending, &processed)
	if err != nil {
		t.Fatal(err)
	}
	if sent != l.Events || pending != 0 || processed != l.Events {
		t.Errorf("the outbox holds %d sent events and %d others, the inbox %d; want the %d events of the run in both and none unsent",
			sent, pending, processed, l.Events)
	}

	// The relay and the consumer wrote their log next to the report.
	logs, err := filepath.Glob(filepath.Join(h.cfg.ReportsDir, "smoke-*-pipeline.log"))
	if err != nil || len(logs) != 1 {
		t.Errorf("the logs of the pipeline are %q (error %v), want one", logs, err)
	}
}

// A pipeline that cannot start is no run to judge: the harness says why,
// writes no report and leaves nothing running.
func TestRunRefusesAPipelineThatCannotStart(t *testing.T) {
	tests := []struct {
		name    string
		change  func(t *testing.T, h *harness)
		wantErr string
	}{
		{
			// Refused before anything is started: the service binary does
			// not exist.
			name: "no connection string",
			change: func(t *testing.T, h *harness) {
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "WALLET_POSTGRES_DSN is not set",
		},
		{
			name: "no address of Kafka",
			change: func(t *testing.T, h *harness) {
				h.cfg.PostgresDSN = "postgres://wallet:" + passwordOfTheTest + "@" + freeAddr(t) + "/pocketbook?sslmode=disable"
				h.cfg.KafkaBroker = ""
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "the address of Kafka is not given",
		},
		{
			// As on a stand whose migrations were not applied.
			name: "a database without the tables of the outbox",
			change: func(t *testing.T, h *harness) {
				h.cfg.PostgresDSN = databaseWithoutTables(t)
			},
			wantErr: "outbox: ",
		},
		{
			name: "a Kafka that is away",
			change: func(t *testing.T, h *harness) {
				h.cfg.PostgresDSN = newDatabase(t)
				h.cfg.KafkaBroker = freeAddr(t)
			},
			wantErr: "the Kafka of the stand did not create the topic load.soak",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, "smoke", withPipeline)
			tt.change(t, h)

			start := time.Now()
			passed, err := h.run(context.Background(), t)
			if err == nil {
				t.Fatalf("run succeeded (passed = %v), want an error with %q", passed, tt.wantErr)
			}
			if passed {
				t.Error("a run that was refused passed")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("run error = %q, want it to contain %q", err, tt.wantErr)
			}
			if strings.Contains(err.Error(), passwordOfTheTest) {
				t.Errorf("run error shows the password of the connection string: %q", err)
			}
			// A broker that is away costs the harness its timeout and no more.
			if elapsed := time.Since(start); elapsed > 2*hangAfter+startTimeout {
				t.Errorf("run gave up after %s", elapsed)
			}
			if h.report(t) != nil {
				t.Error("a report was written for a run that did not happen")
			}
		})
	}
}

// An interrupt stops the writers, the relay and the consumer with the rest,
// and the run is not judged by the events that were on their way.
func TestInterruptStopsThePipeline(t *testing.T) {
	h := newHarness(t, "smoke", `{"smoke": {"rate": 10, "pipeline_rate": 50, "duration": "30s", "budgets": {
		"errors": 0, "pipeline_lost": 0}}}`)
	h.cfg.PostgresDSN = newDatabase(t)
	t.Setenv(dsnVariable, h.cfg.PostgresDSN)
	t.Setenv(k6SummaryEnv, cleanSummary)

	ctx, interrupt := context.WithCancel(context.Background())
	defer interrupt()
	// The interrupt comes once the pipeline has carried something.
	h.cfg.SampleEvery = 50 * time.Millisecond
	started := time.Now()
	time.AfterFunc(3*time.Second, interrupt)

	passed, err := run(ctx, h.cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if passed {
		t.Error("an interrupted run passed")
	}
	if elapsed := time.Since(started); elapsed > 20*time.Second {
		t.Errorf("run returned after %s, want it not to wait for the load of 30 s", elapsed)
	}
	written := h.report(t)
	if written == nil || !strings.Contains(strings.Join(written.Failures, "\n"), "interrupted") {
		t.Fatalf("report = %+v, want the interrupt named as the failure", written)
	}
	if written.Outcome != nil || len(written.Checks) != 0 {
		t.Errorf("report judges the run (%d checks), want an interrupted run left unjudged", len(written.Checks))
	}
}
