// Package indextest is the shared conformance suite for index.Index implementations. Every
// implementation (internal/index/fake, M1's sidecar client and cgo shim) must pass Run.
//
//	func TestConformance(t *testing.T) {
//		indextest.Run(t, indextest.Options{MinRecall: 0.95}, func(t *testing.T, dim int, capacity uint64) index.Index {
//			...
//		})
//	}
//
// The suite uses the l2 metric throughout; the factory must build an l2 index.
package indextest

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/praveenkullu/vectorstore/internal/index"
)

// Factory returns a fresh, empty l2 index of the given dimension and capacity (max_elements).
// The suite closes it.
type Factory func(t *testing.T, dim int, capacity uint64) index.Index

type Options struct {
	// MinRecall is the recall@10 floor for the brute-force comparison: 1.0 for exact indexes,
	// 0.95 for hnswlib at ef_search=64, M=16 (the M1 done criterion).
	MinRecall float64
	// EfSearch is passed to every Search call. 0 means 64.
	EfSearch int
}

const dim = 16

func Run(t *testing.T, opts Options, newIndex Factory) {
	if opts.EfSearch == 0 {
		opts.EfSearch = 64
	}
	ef := opts.EfSearch
	ctx := context.Background()
	open := func(t *testing.T, capacity uint64) index.Index {
		t.Helper()
		x := newIndex(t, dim, capacity)
		t.Cleanup(func() { x.Close() })
		return x
	}

	t.Run("NearestFirst", func(t *testing.T) {
		x := open(t, 100)
		vecs := randomVectors(1, 50)
		mustAddBatch(t, x, "ns", seqIDs(50), vecs)
		got := mustSearch(t, x, "ns", vecs[7], 10, ef)
		if len(got) == 0 || got[0].ID != 7 {
			t.Fatalf("query equal to vector 7 should return it first, got %v", got)
		}
		for i := 1; i < len(got); i++ {
			if got[i].Distance < got[i-1].Distance {
				t.Fatalf("results not sorted nearest first: %v", got)
			}
		}
	})

	t.Run("KLargerThanLiveSet", func(t *testing.T) {
		x := open(t, 100)
		mustAddBatch(t, x, "ns", seqIDs(3), randomVectors(2, 3))
		if got := mustSearch(t, x, "ns", randomVectors(3, 1)[0], 10, ef); len(got) != 3 {
			t.Fatalf("want all 3 live vectors, got %d", len(got))
		}
	})

	t.Run("MarkDeleteExcludesFromSearch", func(t *testing.T) {
		x := open(t, 100)
		vecs := randomVectors(4, 20)
		mustAddBatch(t, x, "ns", seqIDs(20), vecs)
		if err := x.MarkDelete(ctx, "ns", 5); err != nil {
			t.Fatal(err)
		}
		for _, n := range mustSearch(t, x, "ns", vecs[5], 20, ef) {
			if n.ID == 5 {
				t.Fatalf("tombstoned id 5 returned by Search")
			}
		}
	})

	t.Run("MarkDeleteUnknownIsErrNotFound", func(t *testing.T) {
		x := open(t, 100)
		mustAddBatch(t, x, "ns", seqIDs(2), randomVectors(5, 2))
		if err := x.MarkDelete(ctx, "ns", 999); !errors.Is(err, index.ErrNotFound) {
			t.Fatalf("want ErrNotFound, got %v", err)
		}
		if err := x.MarkDelete(ctx, "other-ns", 0); !errors.Is(err, index.ErrNotFound) {
			t.Fatalf("id 0 exists only in another namespace: want ErrNotFound, got %v", err)
		}
	})

	t.Run("AddReplacesExistingID", func(t *testing.T) {
		x := open(t, 100)
		vecs := randomVectors(6, 20)
		mustAddBatch(t, x, "ns", seqIDs(20), vecs)
		// Move id 3 onto vector 11's position; a query at that position must now find both.
		if err := x.Add(ctx, "ns", 3, vecs[11]); err != nil {
			t.Fatal(err)
		}
		got := mustSearch(t, x, "ns", vecs[11], 2, ef)
		if len(got) != 2 || !containsID(got, 3) || !containsID(got, 11) {
			t.Fatalf("after replace, want ids {3, 11} nearest to vector 11, got %v", got)
		}
		if s := mustStats(t, x); s.Live != 20 {
			t.Fatalf("replace must not change the live count: want 20, got %d", s.Live)
		}
	})

	t.Run("ReAddAfterDelete", func(t *testing.T) {
		x := open(t, 100)
		vecs := randomVectors(7, 10)
		mustAddBatch(t, x, "ns", seqIDs(10), vecs)
		if err := x.MarkDelete(ctx, "ns", 4); err != nil {
			t.Fatal(err)
		}
		if err := x.Add(ctx, "ns", 4, vecs[4]); err != nil {
			t.Fatal(err)
		}
		if got := mustSearch(t, x, "ns", vecs[4], 1, ef); len(got) != 1 || got[0].ID != 4 {
			t.Fatalf("re-added id 4 should be found again, got %v", got)
		}
	})

	t.Run("NamespaceIsolation", func(t *testing.T) {
		x := open(t, 100)
		mustAddBatch(t, x, "a", seqIDs(10), randomVectors(8, 10))
		if got := mustSearch(t, x, "b", randomVectors(9, 1)[0], 5, ef); len(got) != 0 {
			t.Fatalf("namespace b is empty, got %v", got)
		}
	})

	t.Run("StatsCounts", func(t *testing.T) {
		x := open(t, 100)
		mustAddBatch(t, x, "ns", seqIDs(10), randomVectors(10, 10))
		if err := x.MarkDelete(ctx, "ns", 2); err != nil {
			t.Fatal(err)
		}
		s := mustStats(t, x)
		if s.Live != 9 || s.Tombstoned != 1 || s.Capacity != 100 || s.Dim != dim {
			t.Fatalf("want live=9 tombstoned=1 capacity=100 dim=%d, got %+v", dim, s)
		}
	})

	t.Run("AtCapacityFailsLoudly", func(t *testing.T) {
		x := open(t, 10)
		vecs := randomVectors(11, 12)
		mustAddBatch(t, x, "ns", seqIDs(10), vecs[:10])
		if err := x.Add(ctx, "ns", 10, vecs[10]); !errors.Is(err, index.ErrAtCapacity) {
			t.Fatalf("11th vector into capacity 10: want ErrAtCapacity, got %v", err)
		}
		// A tombstone keeps its slot until its id is re-added (the max_elements trap).
		if err := x.MarkDelete(ctx, "ns", 0); err != nil {
			t.Fatal(err)
		}
		if err := x.Add(ctx, "ns", 11, vecs[11]); !errors.Is(err, index.ErrAtCapacity) {
			t.Fatalf("a tombstone must not free a slot for a new id: want ErrAtCapacity, got %v", err)
		}
		if err := x.Add(ctx, "ns", 0, vecs[11]); err != nil {
			t.Fatalf("re-adding a tombstoned id reuses its slot, got %v", err)
		}
	})

	t.Run("SnapshotLoadRoundTrip", func(t *testing.T) {
		dir := t.TempDir()
		x := open(t, 200)
		vecs := randomVectors(12, 150)
		mustAddBatch(t, x, "ns", seqIDs(150), vecs)
		mustAddBatch(t, x, "other", seqIDs(5), vecs[:5])
		for _, id := range []uint64{3, 30, 99} {
			if err := x.MarkDelete(ctx, "ns", id); err != nil {
				t.Fatal(err)
			}
		}
		queries := randomVectors(13, 10)
		if err := x.Snapshot(ctx, dir); err != nil {
			t.Fatal(err)
		}
		y := open(t, 200)
		if err := y.Load(ctx, dir); err != nil {
			t.Fatal(err)
		}
		if a, b := mustStats(t, x), mustStats(t, y); a != b {
			t.Fatalf("stats differ after Load: before %+v, after %+v", a, b)
		}
		for _, q := range queries {
			before := mustSearch(t, x, "ns", q, 10, ef)
			after := mustSearch(t, y, "ns", q, 10, ef)
			if !sameIDs(before, after) {
				t.Fatalf("search differs after Load:\nbefore %v\nafter  %v", before, after)
			}
		}
		if got := mustSearch(t, y, "other", vecs[0], 5, ef); len(got) != 5 {
			t.Fatalf("namespace other lost on Load: got %v", got)
		}
	})

	t.Run("RecallAgainstBruteForce", func(t *testing.T) {
		const n, nq, k = 2000, 100, 10
		x := open(t, n)
		vecs := randomVectors(14, n)
		ids := seqIDs(n)
		for i := 0; i < n; i += 500 {
			mustAddBatch(t, x, "ns", ids[i:i+500], vecs[i:i+500])
		}
		var hits int
		for _, q := range randomVectors(15, nq) {
			truth := bruteForce(vecs, q, k)
			for _, nb := range mustSearch(t, x, "ns", q, k, ef) {
				if truth[nb.ID] {
					hits++
				}
			}
		}
		recall := float64(hits) / float64(nq*k)
		if recall < opts.MinRecall {
			t.Fatalf("recall@%d = %.4f, want >= %.4f", k, recall, opts.MinRecall)
		}
		t.Logf("recall@%d = %.4f", k, recall)
	})
}

func randomVectors(seed uint64, n int) [][]float32 {
	r := rand.New(rand.NewPCG(seed, seed))
	out := make([][]float32, n)
	for i := range out {
		v := make([]float32, dim)
		for j := range v {
			v[j] = r.Float32()
		}
		out[i] = v
	}
	return out
}

func seqIDs(n int) []uint64 {
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i)
	}
	return ids
}

// bruteForce returns the ids (= positions in vecs) of the k exact nearest neighbours under l2.
func bruteForce(vecs [][]float32, q []float32, k int) map[uint64]bool {
	type cand struct {
		id uint64
		d  float64
	}
	c := make([]cand, len(vecs))
	for i, v := range vecs {
		var s float64
		for j := range v {
			d := float64(v[j] - q[j])
			s += d * d
		}
		c[i] = cand{uint64(i), math.Sqrt(s)}
	}
	sort.Slice(c, func(i, j int) bool { return c[i].d < c[j].d })
	out := map[uint64]bool{}
	for _, x := range c[:k] {
		out[x.id] = true
	}
	return out
}

func mustAddBatch(t *testing.T, x index.Index, ns string, ids []uint64, vecs [][]float32) {
	t.Helper()
	if err := x.AddBatch(context.Background(), ns, ids, vecs); err != nil {
		t.Fatalf("AddBatch: %v", err)
	}
}

func mustSearch(t *testing.T, x index.Index, ns string, q []float32, k, ef int) []index.Neighbor {
	t.Helper()
	got, err := x.Search(context.Background(), ns, q, k, ef)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	return got
}

func mustStats(t *testing.T, x index.Index) index.Stats {
	t.Helper()
	s, err := x.Stats(context.Background())
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	return s
}

func containsID(ns []index.Neighbor, id uint64) bool {
	for _, n := range ns {
		if n.ID == id {
			return true
		}
	}
	return false
}

func sameIDs(a, b []index.Neighbor) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID {
			return false
		}
	}
	return true
}
