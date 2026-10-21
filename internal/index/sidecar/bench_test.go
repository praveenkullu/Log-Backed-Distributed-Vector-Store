package sidecar_test

import (
	"context"
	"flag"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

var benchN = flag.Int("sidecar.n", 100_000, "vectors loaded before BenchmarkSearch")

// Run with: go test ./internal/index/sidecar -run '^$' -bench . -benchtime 5000x -sidecar.n 1000000
// Reports AddBatch throughput (batches of 100, as VS_INSERT_BATCH_SIZE) and Search p50/p99
// over gRPC at efSearch 64, k 10, dim 128.
func BenchmarkSearch(b *testing.B) {
	const dim, batch = 128, 100
	ctx := context.Background()
	addr := startSidecarB(b)
	c := openB(b, addr, dim, uint64(*benchN))
	defer c.Close()

	r := rand.New(rand.NewPCG(1, 2))
	vec := func() []float32 {
		v := make([]float32, dim)
		for i := range v {
			v[i] = r.Float32()
		}
		return v
	}
	start := time.Now()
	for i := 0; i < *benchN; i += batch {
		ids := make([]uint64, 0, batch)
		vecs := make([][]float32, 0, batch)
		for j := i; j < min(i+batch, *benchN); j++ {
			ids = append(ids, uint64(j))
			vecs = append(vecs, vec())
		}
		if err := c.AddBatch(ctx, "ns", ids, vecs); err != nil {
			b.Fatal(err)
		}
	}
	insertRate := float64(*benchN) / time.Since(start).Seconds()

	lat := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := vec()
		t0 := time.Now()
		if _, err := c.Search(ctx, "ns", q, 10, 64); err != nil {
			b.Fatal(err)
		}
		lat = append(lat, time.Since(t0))
	}
	b.StopTimer()
	slices.Sort(lat)
	pct := func(p float64) float64 { return float64(lat[int(p*float64(len(lat)-1))].Microseconds()) }
	b.ReportMetric(pct(0.50), "p50_us")
	b.ReportMetric(pct(0.99), "p99_us")
	b.ReportMetric(insertRate, "inserts/s") // after ResetTimer, which clears reported metrics
}
