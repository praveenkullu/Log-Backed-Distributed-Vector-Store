package consumer

import (
	"maps"
	"sync"
)

// Offsets tracks, per owned partition, the next offset to apply (the Kafka convention, ADR-003):
// a record at offset o is applied once Get(p) > o. Safe for concurrent reads while the apply
// loop writes.
type Offsets struct {
	mu   sync.RWMutex
	next map[uint32]int64
	hw   map[uint32]int64 // broker high watermarks last seen, for queue depth
}

func NewOffsets(start map[uint32]int64) *Offsets {
	return &Offsets{next: maps.Clone(start), hw: map[uint32]int64{}}
}

// Advance records that every record in recs has been applied.
func (o *Offsets) Advance(recs []Record, hw map[uint32]int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, r := range recs {
		if r.Offset+1 > o.next[r.Partition] {
			o.next[r.Partition] = r.Offset + 1
		}
	}
	for p, h := range hw {
		o.hw[p] = h
	}
}

// Snapshot returns a copy of the per-partition next offsets.
func (o *Offsets) Snapshot() map[uint32]int64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return maps.Clone(o.next)
}

// Min is the smallest next offset over owned partitions (0 when none are owned). It feeds
// AppliedOffsetResponse.min_applied_offset and the conservative min_offset check.
func (o *Offsets) Min() int64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	first, m := true, int64(0)
	for _, n := range o.next {
		if first || n < m {
			m, first = n, false
		}
	}
	return m
}

// Total is the number of records applied across partitions; checkpoint directories are named
// by it, so it only grows.
func (o *Offsets) Total() int64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	var t int64
	for _, n := range o.next {
		t += n
	}
	return t
}

// QueueDepth is the number of records the broker had, as of the last fetch, that are not yet
// applied: the lag that the week-2 tail-buffer gate measures.
func (o *Offsets) QueueDepth() int64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	var d int64
	for p, h := range o.hw {
		if n, ok := o.next[p]; ok && h > n {
			d += h - n
		}
	}
	return d
}
