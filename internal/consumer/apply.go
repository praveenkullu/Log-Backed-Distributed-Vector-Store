package consumer

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/praveenkullu/vectorstore/internal/index"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// Applier turns records into index calls. Inserts are batched per index namespace (one graph
// per namespace and partition, ADR-003) up to batchSize; a delete first flushes its namespace's
// pending inserts, so every id's operations reach the index in log order.
type Applier struct {
	idx       index.Index
	batchSize int

	// UnknownDeletes counts deletes of ids the index never had. They are skipped, not fatal: a
	// runbook may delete an id whose insert fell before a replay's start.
	UnknownDeletes uint64
}

func NewApplier(idx index.Index, batchSize int) *Applier {
	return &Applier{idx: idx, batchSize: batchSize}
}

type pending struct {
	ids  []uint64
	vecs [][]float32
}

// Apply applies recs in order. On error nothing after the failing call has been applied, and
// the caller must not advance offsets past recs: the safe reaction is to stop and recover.
// index.ErrAtCapacity is returned wrapped, never swallowed.
func (a *Applier) Apply(ctx context.Context, recs []Record) error {
	batches := map[string]*pending{}
	var order []string // flush order is deterministic, which keeps replays reproducible
	flush := func(ns string) error {
		b := batches[ns]
		if b == nil || len(b.ids) == 0 {
			return nil
		}
		if err := a.idx.AddBatch(ctx, ns, b.ids, b.vecs); err != nil {
			return fmt.Errorf("consumer: AddBatch %d vectors into %q: %w", len(b.ids), ns, err)
		}
		b.ids, b.vecs = b.ids[:0], b.vecs[:0]
		return nil
	}
	var lr pb.LogRecord
	for _, r := range recs {
		if err := proto.Unmarshal(r.Value, &lr); err != nil {
			return fmt.Errorf("consumer: partition %d offset %d: undecodable record: %w", r.Partition, r.Offset, err)
		}
		ns := index.PartitionNamespace(lr.Namespace, r.Partition)
		switch lr.Op {
		case pb.LogRecord_INSERT:
			b := batches[ns]
			if b == nil {
				b = &pending{}
				batches[ns] = b
				order = append(order, ns)
			}
			b.ids = append(b.ids, lr.Id)
			b.vecs = append(b.vecs, lr.Values)
			if len(b.ids) >= a.batchSize {
				if err := flush(ns); err != nil {
					return err
				}
			}
		case pb.LogRecord_DELETE:
			if err := flush(ns); err != nil {
				return err
			}
			err := a.idx.MarkDelete(ctx, ns, lr.Id)
			if errors.Is(err, index.ErrNotFound) {
				a.UnknownDeletes++
			} else if err != nil {
				return fmt.Errorf("consumer: MarkDelete %d in %q: %w", lr.Id, ns, err)
			}
		default:
			return fmt.Errorf("consumer: partition %d offset %d: unknown op %v", r.Partition, r.Offset, lr.Op)
		}
		lr.Reset()
	}
	for _, ns := range order {
		if err := flush(ns); err != nil {
			return err
		}
	}
	return nil
}
