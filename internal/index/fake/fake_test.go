package fake_test

import (
	"testing"

	"github.com/praveenkullu/vectorstore/internal/index"
	"github.com/praveenkullu/vectorstore/internal/index/fake"
	"github.com/praveenkullu/vectorstore/internal/index/indextest"
)

func TestConformance(t *testing.T) {
	// Brute force is exact, so recall@10 must be exactly 1.0.
	indextest.Run(t, indextest.Options{MinRecall: 1.0}, func(t *testing.T, dim int, capacity uint64) index.Index {
		x, err := fake.New(dim, fake.L2, capacity)
		if err != nil {
			t.Fatal(err)
		}
		return x
	})
}

func TestAddBatchAtCapacityAppliesNothing(t *testing.T) {
	x, err := fake.New(2, fake.L2, 3)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := x.AddBatch(ctx, "ns", []uint64{1, 2, 3, 4}, [][]float32{{0, 0}, {1, 1}, {2, 2}, {3, 3}}); err != index.ErrAtCapacity {
		t.Fatalf("want ErrAtCapacity, got %v", err)
	}
	if s, _ := x.Stats(ctx); s.Live != 0 {
		t.Fatalf("a rejected batch must apply nothing, live=%d", s.Live)
	}
}

func TestMetrics(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		metric fake.Metric
		want   uint64 // nearest id to query {1, 0}
	}{
		{fake.L2, 1},     // {0.9, 0} is closest in space
		{fake.IP, 2},     // {5, 0} has the largest dot product
		{fake.Cosine, 1}, // {0.9, 0} and {5, 0} tie at angle 0; lower id wins
	} {
		x, err := fake.New(2, tc.metric, 10)
		if err != nil {
			t.Fatal(err)
		}
		if err := x.AddBatch(ctx, "ns", []uint64{1, 2, 3}, [][]float32{{0.9, 0}, {5, 0}, {0, 1}}); err != nil {
			t.Fatal(err)
		}
		got, err := x.Search(ctx, "ns", []float32{1, 0}, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got[0].ID != tc.want {
			t.Errorf("%s: want id %d nearest, got %v", tc.metric, tc.want, got)
		}
	}
}

func TestLoadRejectsMismatchedDim(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	a, _ := fake.New(2, fake.L2, 10)
	if err := a.Snapshot(ctx, dir); err != nil {
		t.Fatal(err)
	}
	b, _ := fake.New(3, fake.L2, 10)
	if err := b.Load(ctx, dir); err == nil {
		t.Fatal("loading a dim-2 snapshot into a dim-3 index must fail")
	}
}
