package main

import (
	"strings"
	"testing"
)

// The lines of kafka-get-offsets.sh are read by partition, and a line that
// is not an offset of a dead-letter topic is an error, not a zero.
func TestParseDLQOffsets(t *testing.T) {
	tests := []struct {
		name    string
		out     string
		want    dlqOffsets
		wantErr string
	}{
		{
			name: "two topics",
			out:  "bet.events.dlq:0:3\nbet.events.dlq:1:0\nfeed.odds.dlq:0:12\n",
			want: dlqOffsets{"bet.events.dlq:0": 3, "bet.events.dlq:1": 0, "feed.odds.dlq:0": 12},
		},
		{name: "a topic of the bets", out: "bet.events:0:7\n", wantErr: "want topic:partition:offset"},
		{name: "a warning of the tool", out: "WARN unknown config\nbet.events.dlq:0:1\n", wantErr: "WARN"},
		{name: "nothing", out: "\n", wantErr: "named no dead-letter topic"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseDLQOffsets(tt.out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error %v, want one that says %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("offsets = %v, want %v", got, tt.want)
			}
			for partition, offset := range tt.want {
				if got[partition] != offset {
					t.Errorf("%s = %d, want %d", partition, got[partition], offset)
				}
			}
		})
	}
}

// The dead letters of a run are what the topics grew by, partition by
// partition, whatever became of the consumer that wrote them.
func TestDeadLetters(t *testing.T) {
	before := dlqOffsets{"bet.events.dlq:0": 3, "feed.odds.dlq:0": 12}
	tests := []struct {
		name  string
		after dlqOffsets
		want  int64
	}{
		{name: "none", after: before, want: 0},
		{name: "two in two topics", after: dlqOffsets{"bet.events.dlq:0": 4, "feed.odds.dlq:0": 13}, want: 2},
		{name: "a partition not read before", after: dlqOffsets{"bet.events.dlq:0": 3, "feed.odds.dlq:0": 12, "bet.events.dlq:1": 2}, want: 2},
		{name: "a topic made again", after: dlqOffsets{"bet.events.dlq:0": 0, "feed.odds.dlq:0": 12}, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := deadLetters(before, tt.after); got != tt.want {
				t.Errorf("deadLetters = %d, want %d", got, tt.want)
			}
		})
	}
}
