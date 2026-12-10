package kafkax

import "testing"

// The commit follows the first unprocessed record, never the last processed
// one: RM-0004 AC-06 rests on this arithmetic, and the tests with a real broker
// check it from the outside.
func TestOffsets(t *testing.T) {
	type step struct {
		take   int64 // an offset to take, when finish is false
		finish bool
		offset int64 // the offset to finish
	}
	take := func(offset int64) step { return step{take: offset} }
	finish := func(offset int64) step { return step{finish: true, offset: offset} }

	tests := []struct {
		name  string
		steps []step

		wantCommittable    int64
		wantHasCommittable bool
		wantPosition       int64
		wantHasPosition    bool
		wantUnfinished     int
	}{
		{
			name: "nothing seen",
		},
		{
			name:            "taken, nothing processed",
			steps:           []step{take(5), take(6)},
			wantPosition:    5,
			wantHasPosition: true,
			wantUnfinished:  2,
		},
		{
			name:               "processed in order",
			steps:              []step{take(5), take(6), take(7), finish(5), finish(6), finish(7)},
			wantCommittable:    8,
			wantHasCommittable: true,
			wantPosition:       8,
			wantHasPosition:    true,
		},
		{
			// The first record is still being tried: nothing may be
			// committed, however much is done after it.
			name:            "the later records are processed first",
			steps:           []step{take(5), take(6), take(7), finish(7), finish(6)},
			wantPosition:    5,
			wantHasPosition: true,
			wantUnfinished:  3,
		},
		{
			name:               "the gap closes",
			steps:              []step{take(5), take(6), take(7), finish(7), finish(6), finish(5)},
			wantCommittable:    8,
			wantHasCommittable: true,
			wantPosition:       8,
			wantHasPosition:    true,
		},
		{
			name:               "a record in the middle is not processed",
			steps:              []step{take(0), take(1), take(2), take(3), finish(0), finish(1), finish(3)},
			wantCommittable:    2,
			wantHasCommittable: true,
			wantPosition:       2,
			wantHasPosition:    true,
			wantUnfinished:     2,
		},
		{
			// A compacted topic has no record at some offsets: the commit
			// names the offset after the last processed record.
			name:               "offsets with gaps",
			steps:              []step{take(10), take(14), take(20), finish(10), finish(14)},
			wantCommittable:    15,
			wantHasCommittable: true,
			wantPosition:       20,
			wantHasPosition:    true,
			wantUnfinished:     1,
		},
		{
			name:               "more is taken after everything was processed",
			steps:              []step{take(0), finish(0), take(1), take(2), finish(2)},
			wantCommittable:    1,
			wantHasCommittable: true,
			wantPosition:       1,
			wantHasPosition:    true,
			wantUnfinished:     2,
		},
		{
			name:            "an offset that was never taken",
			steps:           []step{take(3), finish(4), finish(2)},
			wantPosition:    3,
			wantHasPosition: true,
			wantUnfinished:  1,
		},
		{
			name:               "a record finished twice",
			steps:              []step{take(0), take(1), finish(0), finish(0)},
			wantCommittable:    1,
			wantHasCommittable: true,
			wantPosition:       1,
			wantHasPosition:    true,
			wantUnfinished:     1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var o offsets
			for _, s := range tt.steps {
				if s.finish {
					o.finish(s.offset)
				} else {
					o.take(s.take, 0)
				}
			}

			if o.hasCommittable != tt.wantHasCommittable {
				t.Errorf("hasCommittable = %t, want %t", o.hasCommittable, tt.wantHasCommittable)
			}
			if tt.wantHasCommittable && o.committable != tt.wantCommittable {
				t.Errorf("committable = %d, want %d", o.committable, tt.wantCommittable)
			}
			position, hasPosition := o.position()
			if hasPosition != tt.wantHasPosition {
				t.Errorf("position is known = %t, want %t", hasPosition, tt.wantHasPosition)
			}
			if tt.wantHasPosition && position != tt.wantPosition {
				t.Errorf("position = %d, want %d", position, tt.wantPosition)
			}
			if len(o.unfinished) != tt.wantUnfinished {
				t.Errorf("unfinished records = %d, want %d", len(o.unfinished), tt.wantUnfinished)
			}
		})
	}
}

// The commit carries the leader epoch of the last record before it.
func TestOffsetsKeepTheEpochOfTheLastProcessedRecord(t *testing.T) {
	var o offsets
	o.take(0, 3)
	o.take(1, 3)
	o.take(2, 4)
	o.finish(1)
	o.finish(0)
	if o.committable != 2 || o.epoch != 3 {
		t.Errorf("committable = %d with epoch %d, want 2 with epoch 3", o.committable, o.epoch)
	}
	o.finish(2)
	if o.committable != 3 || o.epoch != 4 {
		t.Errorf("committable = %d with epoch %d, want 3 with epoch 4", o.committable, o.epoch)
	}
}
