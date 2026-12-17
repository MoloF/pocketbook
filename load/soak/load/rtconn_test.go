package load

import (
	"testing"
	"time"
)

// A client checks every message of a topic against what it asked: a
// snapshot first, then deltas with a growing seq; a delta of a topic being
// left is passed by, and a topic never asked for is a violation.
func TestTopicMessage_seq(t *testing.T) {
	tests := []struct {
		name     string
		messages []serverMessage
		want     int
	}{
		{name: "snapshot and growing deltas", messages: []serverMessage{
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
			{Type: "delta", Topic: "market:m1", Seq: 5, Data: []byte(`{"selections":[]}`)},
			{Type: "delta", Topic: "market:m1", Seq: 9, Data: []byte(`{"selections":[]}`)},
		}},
		{name: "a delta before the snapshot", want: 1, messages: []serverMessage{
			{Type: "delta", Topic: "market:m1", Seq: 5, Data: []byte(`{"selections":[]}`)},
		}},
		{name: "a seq that does not grow", want: 1, messages: []serverMessage{
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
			{Type: "delta", Topic: "market:m1", Seq: 4, Data: []byte(`{"selections":[]}`)},
		}},
		{name: "a second snapshot", want: 1, messages: []serverMessage{
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
			{Type: "snapshot", Topic: "market:m1", Seq: 4},
		}},
		{name: "a topic never asked for", want: 1, messages: []serverMessage{
			{Type: "snapshot", Topic: "market:other", Seq: 0},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, c := testPlayer()
			c.topics["market:m1"] = &topicSeq{}
			for _, m := range tt.messages {
				c.topicMessage(m, time.Now())
			}
			if got := p.rt.tally.violations; got != tt.want {
				t.Errorf("%d violations (%s), want %d", got, p.rt.tally.firstViolation, tt.want)
			}
		})
	}

	p, c := testPlayer()
	c.topics["market:m1"] = &topicSeq{snapshot: true, seq: 7, leaving: true}
	c.topicMessage(serverMessage{Type: "delta", Topic: "market:m1", Seq: 3, Data: []byte(`{"selections":[]}`)}, time.Now())
	if p.rt.tally.violations != 0 {
		t.Errorf("a delta of a topic being left counted: %s", p.rt.tally.firstViolation)
	}
}
