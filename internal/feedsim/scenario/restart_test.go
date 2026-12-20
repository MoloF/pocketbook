package scenario

import (
	"testing"

	"google.golang.org/protobuf/proto"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

// A simulator stopped and started again with its seed makes the same
// markets: the stop publishes the results of those still live, and the next
// life publishes them again at their end. Every version of a market's
// result is then the same message, the stop's and the end's: settlement
// keeps the first version 1 it gets and sends another one to the dead
// letters. The stop falls at several steps, with corrections on.
func TestScenario_restartSameResults(t *testing.T) {
	p := testParams()
	p.CorrectionParts, p.CorrectionDelay = 2000, 10
	for _, stop := range []int{1, 97, 250, 1234} {
		first := New(7, p, standTopics())
		records := append(stepsOf(first, stop), first.EndAll()...)
		second := New(7, p, standTopics())
		records = append(records, stepsOf(second, stop+p.Lifetime+p.CorrectionDelay)...)

		results := map[string][]byte{}
		var again int
		for _, r := range records {
			result, is := r.Event.(*feedv1.ResultReported)
			if !is {
				continue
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
				t.Errorf("stopped at step %d: %s comes again with other outcomes", stop, key)
			default:
				again++
			}
		}
		if again == 0 {
			t.Errorf("stopped at step %d: no result came twice, the case shows nothing", stop)
		}
	}
}
