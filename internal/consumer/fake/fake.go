// Package fake is an in-memory partitioned log and a consumer.Source over it, so the apply,
// offset, checkpoint and replay logic can be tested with no broker.
package fake

import (
	"context"
	"sync"

	"github.com/praveenkullu/vectorstore/internal/consumer"
)

// Log is an append-only partitioned log, safe for concurrent use.
type Log struct {
	mu         sync.Mutex
	partitions map[uint32][][]byte
	changed    chan struct{} // closed and replaced on every append
}

func NewLog() *Log {
	return &Log{partitions: map[uint32][][]byte{}, changed: make(chan struct{})}
}

// Append writes value to partition p and returns its offset.
func (l *Log) Append(p uint32, value []byte) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.partitions[p] = append(l.partitions[p], value)
	close(l.changed)
	l.changed = make(chan struct{})
	return int64(len(l.partitions[p]) - 1)
}

// End returns the offset one past the last record in p.
func (l *Log) End(p uint32) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return int64(len(l.partitions[p]))
}

// Source returns a new reader. MaxBatch caps records per Poll (0 = unlimited) so tests can
// exercise partial fetches.
func (l *Log) Source(maxBatch int) *Source {
	return &Source{log: l, maxBatch: maxBatch, assigned: make(chan struct{})}
}

type Source struct {
	log      *Log
	maxBatch int
	mu       sync.Mutex
	next     map[uint32]int64
	assigned chan struct{} // closed and replaced on Assign, waking a blocked Poll
}

var _ consumer.Source = (*Source)(nil)

func (s *Source) Assign(start map[uint32]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next = make(map[uint32]int64, len(start))
	for p, off := range start {
		s.next[p] = off
	}
	close(s.assigned)
	s.assigned = make(chan struct{})
	return nil
}

func (s *Source) Poll(ctx context.Context) (consumer.Fetch, error) {
	for {
		s.mu.Lock()
		assigned := s.assigned
		s.mu.Unlock()
		s.log.mu.Lock()
		changed := s.log.changed
		f := s.collectLocked()
		s.log.mu.Unlock()
		if len(f.Records) > 0 {
			return f, nil
		}
		select {
		case <-ctx.Done():
			return consumer.Fetch{}, ctx.Err()
		case <-changed:
		case <-assigned:
		}
	}
}

func (s *Source) collectLocked() consumer.Fetch {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := consumer.Fetch{HighWatermarks: map[uint32]int64{}}
	for p, off := range s.next {
		recs := s.log.partitions[p]
		f.HighWatermarks[p] = int64(len(recs))
		for ; off < int64(len(recs)); off++ {
			if s.maxBatch > 0 && len(f.Records) >= s.maxBatch {
				break
			}
			f.Records = append(f.Records, consumer.Record{Partition: p, Offset: off, Value: recs[off]})
		}
		s.next[p] = off
	}
	return f
}

func (s *Source) Close() {}
