// Package fake is an exact, in-memory, brute-force index.Index for tests of M3 and M4. It needs
// no sidecar and no cgo. Because search is exhaustive, recall@k is always 1.0.
//
// Capacity mirrors hnswlib: a tombstone keeps its slot until the same id is added again, so
// Live+Tombstoned may never exceed Capacity. Adding an id that already exists (live or
// tombstoned) reuses its slot.
package fake

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/praveenkullu/vectorstore/internal/index"
)

// Metric selects the distance function; the names match VS_INDEX_METRIC.
type Metric string

const (
	L2     Metric = "l2"
	IP     Metric = "ip"
	Cosine Metric = "cosine"
)

const snapshotFile = "fake-index.gob"

type entry struct {
	Vec     []float32
	Deleted bool
}

// Index is safe for concurrent use, which is more than the index.Index contract requires.
type Index struct {
	mu       sync.RWMutex
	dim      int
	metric   Metric
	capacity uint64
	data     map[string]map[uint64]*entry // namespace -> id -> entry
	closed   bool
}

var _ index.Index = (*Index)(nil)

// New returns an empty index. capacity plays the role of VS_INDEX_MAX_ELEMENTS.
func New(dim int, metric Metric, capacity uint64) (*Index, error) {
	if dim <= 0 {
		return nil, fmt.Errorf("fake index: dim must be positive, got %d", dim)
	}
	switch metric {
	case L2, IP, Cosine:
	default:
		return nil, fmt.Errorf("fake index: unknown metric %q", metric)
	}
	return &Index{dim: dim, metric: metric, capacity: capacity, data: map[string]map[uint64]*entry{}}, nil
}

func (x *Index) Add(ctx context.Context, namespace string, id uint64, vec []float32) error {
	return x.AddBatch(ctx, namespace, []uint64{id}, [][]float32{vec})
}

// AddBatch is all-or-nothing: on any error, including ErrAtCapacity, nothing is applied.
func (x *Index) AddBatch(ctx context.Context, namespace string, ids []uint64, vecs [][]float32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ids) != len(vecs) {
		return fmt.Errorf("fake index: %d ids but %d vectors", len(ids), len(vecs))
	}
	for i, v := range vecs {
		if len(v) != x.dim {
			return fmt.Errorf("fake index: vector %d has dim %d, want %d", ids[i], len(v), x.dim)
		}
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return errClosed
	}
	ns := x.data[namespace]
	newSlots := map[uint64]bool{}
	for _, id := range ids {
		if _, ok := ns[id]; !ok {
			newSlots[id] = true
		}
	}
	if x.usedLocked()+uint64(len(newSlots)) > x.capacity {
		return index.ErrAtCapacity
	}
	if ns == nil {
		ns = map[uint64]*entry{}
		x.data[namespace] = ns
	}
	for i, id := range ids {
		ns[id] = &entry{Vec: append([]float32(nil), vecs[i]...)}
	}
	return nil
}

func (x *Index) MarkDelete(ctx context.Context, namespace string, id uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return errClosed
	}
	e, ok := x.data[namespace][id]
	if !ok {
		return index.ErrNotFound
	}
	e.Deleted = true
	return nil
}

// Search ignores efSearch: it is always exact. Ties are broken by ascending ID so results are
// deterministic.
func (x *Index) Search(ctx context.Context, namespace string, query []float32, k int, efSearch int) ([]index.Neighbor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if k <= 0 {
		return nil, fmt.Errorf("fake index: k must be positive, got %d", k)
	}
	if len(query) != x.dim {
		return nil, fmt.Errorf("fake index: query has dim %d, want %d", len(query), x.dim)
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	if x.closed {
		return nil, errClosed
	}
	var out []index.Neighbor
	for id, e := range x.data[namespace] {
		if !e.Deleted {
			out = append(out, index.Neighbor{ID: id, Distance: x.distance(query, e.Vec)})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Distance != out[j].Distance {
			return out[i].Distance < out[j].Distance
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > k {
		out = out[:k]
	}
	return out, nil
}

func (x *Index) Stats(ctx context.Context) (index.Stats, error) {
	if err := ctx.Err(); err != nil {
		return index.Stats{}, err
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	s := index.Stats{Capacity: x.capacity, Dim: x.dim}
	for _, ns := range x.data {
		for _, e := range ns {
			if e.Deleted {
				s.Tombstoned++
			} else {
				s.Live++
			}
		}
	}
	return s, nil
}

type image struct {
	Dim      int
	Metric   Metric
	Capacity uint64
	Data     map[string]map[uint64]*entry
}

// Snapshot writes atomically (temp file + rename), so a crash mid-write leaves no partial image.
func (x *Index) Snapshot(ctx context.Context, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	if x.closed {
		return errClosed
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, snapshotFile+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	img := image{Dim: x.dim, Metric: x.metric, Capacity: x.capacity, Data: x.data}
	if err := gob.NewEncoder(tmp).Encode(img); err != nil {
		tmp.Close()
		return fmt.Errorf("fake index: encode snapshot: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(dir, snapshotFile))
}

// Load replaces all state. The snapshot's dim and metric must match this index's.
func (x *Index) Load(ctx context.Context, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := os.Open(filepath.Join(dir, snapshotFile))
	if err != nil {
		return err
	}
	defer f.Close()
	var img image
	if err := gob.NewDecoder(f).Decode(&img); err != nil {
		return fmt.Errorf("fake index: decode snapshot: %w", err)
	}
	if img.Dim != x.dim || img.Metric != x.metric {
		return fmt.Errorf("fake index: snapshot is dim=%d metric=%s, index is dim=%d metric=%s",
			img.Dim, img.Metric, x.dim, x.metric)
	}
	if img.Data == nil {
		img.Data = map[string]map[uint64]*entry{}
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return errClosed
	}
	x.data = img.Data
	return nil
}

func (x *Index) Close() error {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.closed = true
	return nil
}

var errClosed = errors.New("fake index: closed")

func (x *Index) usedLocked() uint64 {
	var n uint64
	for _, ns := range x.data {
		n += uint64(len(ns))
	}
	return n
}

// distance follows hnswlib's conventions: squared L2, 1-dot for ip, 1-cos for cosine.
func (x *Index) distance(a, b []float32) float32 {
	switch x.metric {
	case IP:
		return 1 - dot(a, b)
	case Cosine:
		na, nb := math.Sqrt(float64(dot(a, a))), math.Sqrt(float64(dot(b, b)))
		if na == 0 || nb == 0 {
			return 1
		}
		return 1 - float32(float64(dot(a, b))/(na*nb))
	default:
		var s float32
		for i := range a {
			d := a[i] - b[i]
			s += d * d
		}
		return s
	}
}

func dot(a, b []float32) float32 {
	var s float32
	for i := range a {
		s += a[i] * b[i]
	}
	return s
}
