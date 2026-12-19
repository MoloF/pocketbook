package measure

import (
	"reflect"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// chainRecord is a message of one of the two topics as its sender writes it:
// the key, the timestamp and the header event-type.
func chainRecord(t *testing.T, topic, key string, millis int, event proto.Message) *kgo.Record {
	t.Helper()
	record := &kgo.Record{Topic: topic, Key: []byte(key), Timestamp: at(millis)}
	if event == nil {
		// A tombstone: the type of a state, and no value.
		record.Headers = []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineUpdatedType)}}
		return record
	}
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	record.Value = value
	record.Headers = []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(event.ProtoReflect().Descriptor().FullName())}}
	return record
}

// The harness reads the two topics as the services write them: the odds of
// the feed with the version it numbers them by, the states of the line with
// their odds, status and versions, and the tombstones that take a selection
// out. A message of another type is not the chain's and is skipped.
func TestLineWatch_note(t *testing.T) {
	watch := &LineWatch{view: newLineView()}
	watch.note(chainRecord(t, FeedTopic, "e1", 1000, &feedv1.OddsReceived{
		Envelope: &commonv1.Envelope{EventId: "one", EntityVersion: 4},
		EventId:  "e1", MarketId: "m1", SelectionId: "s1", RawOdds: "2.00",
	}), at(1000))
	watch.note(chainRecord(t, LineTopic, "s1", 1100, &linev1.LineUpdated{
		Envelope: &commonv1.Envelope{EventId: "two", EntityVersion: 9},
		EventId:  "e1", MarketId: "m1", SelectionId: "s1", Odds: "1.90",
		MarketStatus: suspended, FeedVersion: 4,
	}), at(1100))
	// A message of another type on either topic is not the chain's.
	watch.note(chainRecord(t, FeedTopic, "e1", 1200, &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: "three", EntityVersion: 1}, EventId: "e1", MarketId: "m1",
	}), at(1200))
	watch.note(chainRecord(t, LineTopic, "s1", 1300, nil), at(1300))

	feed, line, undecodable := watch.Records()
	wantFeed := []FeedRecord{{At: at(1000), Market: "m1", Selection: "s1", FeedVersion: 4}}
	wantLine := []LineRecord{
		{
			At: at(1100), Selection: "s1", Event: "e1", Market: "m1",
			Odds: "1.90", Status: suspended, Version: 9, FeedVersion: 4,
		},
		{At: at(1300), Selection: "s1", Tombstone: true},
	}
	if !reflect.DeepEqual(feed, wantFeed) {
		t.Errorf("the records of %s = %+v, want %+v", FeedTopic, feed, wantFeed)
	}
	if !reflect.DeepEqual(line, wantLine) {
		t.Errorf("the records of %s = %+v, want %+v", LineTopic, line, wantLine)
	}
	if undecodable != 0 {
		t.Errorf("%d messages could not be read, want none", undecodable)
	}
	// The state and its tombstone leave the view empty.
	if got := watch.Selections(); got != 0 {
		t.Errorf("the view holds %d selections after the tombstone, want none", got)
	}

	t.Run("a message that is no event of its type is counted", func(t *testing.T) {
		broken := &kgo.Record{
			Topic: LineTopic, Key: []byte("s1"), Timestamp: at(1400), Value: []byte("not a LineUpdated"),
			Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineUpdatedType)}},
		}
		watch.note(broken, at(1400))
		if _, _, undecodable := watch.Records(); undecodable != 1 {
			t.Errorf("%d messages could not be read, want 1", undecodable)
		}
	})
}
