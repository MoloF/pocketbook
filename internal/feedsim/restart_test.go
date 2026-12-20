package feedsim

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

// The feed stopped and started again with its seed, through a real broker,
// as a deploy of the stand does it: the stop publishes the results of the
// markets still live, and the second life, which makes the same markets,
// publishes them again at their end. Every version of a market's result in
// the topic is then the same message but for the envelope's clock fields:
// settlement keeps the first version 1 it gets and sends another to the
// dead letters, which a run of kind found by 131 of them.
func TestPublisher_restartSameResults(t *testing.T) {
	ctx := testContext(t)
	writeTo := newTopics(ctx, t)
	cfg := standConfig(t, 42, 500, writeTo)
	// A life of a hundred steps at this rate: events end and are replaced
	// while the first life runs, and the stop finds others live.
	cfg.EventLifetime = 200 * time.Millisecond

	first := startPublisher(t, cfg)
	readRecords(ctx, t, writeTo.Odds, 300)
	first.stop(t)
	firstOdds := recordsIn(ctx, t, writeTo.Odds)

	// The second life passes the step the first stopped at, and a lifetime
	// more: every market the stop gave a result to has ended again.
	second := startPublisher(t, cfg)
	readRecords(ctx, t, writeTo.Odds, 2*firstOdds+200)
	second.stop(t)

	results := map[string][]byte{}
	var again int
	for _, r := range readRecords(ctx, t, writeTo.Results, recordsIn(ctx, t, writeTo.Results)) {
		result, is := publishedOf(t, r).record.Event.(*feedv1.ResultReported)
		if !is {
			t.Fatalf("%s holds a %T", writeTo.Results, result)
		}
		payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		key := result.GetMarketId() + "/" + result.GetEnvelope().String()
		before, seen := results[key]
		switch {
		case !seen:
			results[key] = payload
		case string(before) != string(payload):
			t.Errorf("the result %s comes again with other outcomes", key)
		default:
			again++
		}
	}
	if again == 0 {
		t.Errorf("no result of %d came twice: the second life did not pass the stop of the first", len(results))
	}
}
