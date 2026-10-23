// Package index defines the single seam between index implementations (M1) and the shard
// service (M4). This file is Contract 2 of docs/modules/M00-contracts.md and is frozen: changing
// it needs an ADR in docs/adr/ (ADR-000 rule 4).
//
// Nothing outside internal/index may import an implementation package directly; construct
// implementations through this interface.
package index

import (
	"context"
	"errors"
)

// Index is one HNSW index over one shard's vectors. Implementations are NOT required to be
// safe for concurrent Add and Search; the shard serialises writes on a single goroutine.
type Index interface {
	// Add inserts or replaces a vector. Replacement is MarkDelete + Add (hnswlib has no update).
	Add(ctx context.Context, namespace string, id uint64, vec []float32) error
	// AddBatch exists because per-vector RPC to the sidecar dominates insert cost.
	AddBatch(ctx context.Context, namespace string, ids []uint64, vecs [][]float32) error
	// MarkDelete tombstones an id. Returns ErrNotFound if the id was never added.
	MarkDelete(ctx context.Context, namespace string, id uint64) error
	// Search returns up to k nearest neighbours, nearest first, excluding tombstoned ids.
	Search(ctx context.Context, namespace string, query []float32, k int, efSearch int) ([]Neighbor, error)
	// Stats reports live/tombstoned counts and the configured capacity.
	Stats(ctx context.Context) (Stats, error)
	// Snapshot writes a loadable index image to dir. Used by checkpoint recovery (M3).
	Snapshot(ctx context.Context, dir string) error
	// Load replaces all in-memory state from a Snapshot directory.
	Load(ctx context.Context, dir string) error
	Close() error
}

// MultiSearcher is optional: Search over several namespaces in one call, one result list per
// namespace in the same order. The shard uses it when the index has it (ADR-008).
type MultiSearcher interface {
	SearchMany(ctx context.Context, namespaces []string, query []float32, k int, efSearch int) ([][]Neighbor, error)
}

type Neighbor struct {
	ID       uint64
	Distance float32
}

type Stats struct {
	Live, Tombstoned, Capacity uint64
	Dim                        int
}

var ErrNotFound = errors.New("index: id not found")

// ErrAtCapacity means max_elements is exhausted. Capacity must be sized from the runbook's peak
// live set plus unreclaimed tombstones. The shard must log and fail loudly on it, never drop.
var ErrAtCapacity = errors.New("index: max_elements reached")
