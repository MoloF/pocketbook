package line

import "time"

// Position is where a message of line.odds was: its partition and offset,
// Kafka's time for it, and the partition's end as the fetch that brought it
// saw it.
type Position struct {
	Partition int32
	Offset    int64
	Written   time.Time
	End       int64
}

// partitionProgress is how far a partition's reader has come: it is behind
// while next < end.
type partitionProgress struct {
	// next is the offset after the last message read; end is the
	// partition's end as the last fetch saw it.
	next int64
	end  int64
	// written is when Kafka took the last message read.
	written time.Time
}

// StartFrom gives the copy the ends the partitions with messages had when its
// reader started: the copy is ready once it has read up to them.
func (l *Line) StartFrom(ends map[int32]int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.toReach = ends
	l.started = true
	l.markReady()
}

// Ready is closed once the copy has caught up with the topic as it was when
// the reader started. Until then /healthz answers 503.
func (l *Line) Ready() <-chan struct{} {
	return l.ready
}

// IsReady tells whether Ready is closed.
func (l *Line) IsReady() bool {
	select {
	case <-l.ready:
		return true
	default:
		return false
	}
}

// Lag returns how far behind the copy is: the lag of the partition furthest
// behind, zero when none is.
func (l *Line) Lag() time.Duration {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var worst time.Duration
	for _, progress := range l.partitions {
		if progress.next < progress.end {
			worst = max(worst, l.now().Sub(progress.written))
		}
	}
	return worst
}

// notePosition moves the partition's progress past the message. The caller
// holds mu.
func (l *Line) notePosition(at Position) {
	progress := l.partitions[at.Partition]
	if progress == nil {
		progress = &partitionProgress{}
		l.partitions[at.Partition] = progress
	}
	progress.next = max(progress.next, at.Offset+1)
	progress.end = max(progress.end, at.End)
	progress.written = at.Written
	l.markReady()
}

// markReady closes ready once every partition is read up to its end at the
// start. The caller holds mu. A transaction's control record counts as read
// like any message: the reader asks for them, and a partition that ends with
// one would otherwise never be read to its end.
func (l *Line) markReady() {
	if !l.started || l.IsReady() {
		return
	}
	for partition, end := range l.toReach {
		if progress := l.partitions[partition]; progress == nil || progress.next < end {
			return
		}
	}
	close(l.ready)
}
