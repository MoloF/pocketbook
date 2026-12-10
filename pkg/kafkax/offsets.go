package kafkax

import "sort"

// offsets follows the records of one partition from the moment they are
// taken from Kafka to the moment they are processed, and knows the offset a
// commit may name.
//
// The workers of a partition finish records out of order: the record at
// offset 7 may be done while the one at 5 is still tried again. A commit
// says "everything before this offset is processed", so it may not pass 5,
// however far the other workers have got: after a restart the partition is
// read from the committed offset on, and a record before it never comes
// again.
//
// It is not safe for concurrent use: the partition guards it.
type offsets struct {
	// unfinished holds the records taken and not yet behind the committable
	// offset, in the order they were taken, which is the order of their
	// offsets.
	unfinished []takenRecord

	// committable is the offset a commit may name: every record before it
	// is processed. It means something only once hasCommittable is set:
	// until the first record of the partition is processed there is nothing
	// to commit.
	committable    int64
	hasCommittable bool
	// epoch is the leader epoch of the record just before committable. It
	// goes into the commit, where it lets the next reader of the partition
	// notice that the log was truncated under the offset.
	epoch int32
}

type takenRecord struct {
	offset    int64
	epoch     int32
	processed bool
}

// take notes a record handed to a worker. Records are taken in the order of
// their offsets.
func (o *offsets) take(offset int64, epoch int32) {
	o.unfinished = append(o.unfinished, takenRecord{offset: offset, epoch: epoch})
}

// finish notes that the record at offset is processed and moves the
// committable offset over every record that is now processed with nothing
// unprocessed before it.
func (o *offsets) finish(offset int64) {
	i := sort.Search(len(o.unfinished), func(i int) bool { return o.unfinished[i].offset >= offset })
	if i == len(o.unfinished) || o.unfinished[i].offset != offset {
		// Not a record that was taken: nothing to note.
		return
	}
	o.unfinished[i].processed = true

	done := 0
	for done < len(o.unfinished) && o.unfinished[done].processed {
		// The offset after the record: offsets may have gaps, and the next
		// record is wherever Kafka says it is.
		o.committable = o.unfinished[done].offset + 1
		o.epoch = o.unfinished[done].epoch
		o.hasCommittable = true
		done++
	}
	o.unfinished = o.unfinished[done:]
}

// position returns the offset of the first record that is not processed
// yet, and false when no record of the partition has been seen.
func (o *offsets) position() (int64, bool) {
	if len(o.unfinished) > 0 {
		return o.unfinished[0].offset, true
	}
	return o.committable, o.hasCommittable
}
