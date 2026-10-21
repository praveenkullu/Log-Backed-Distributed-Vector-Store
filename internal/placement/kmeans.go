package placement

import (
	"fmt"
	"math"
	"math/rand/v2"
)

// KMeans fits k centroids to sample with k-means++ seeding and Lloyd iterations under squared
// L2. It is deterministic for a given seed. Run it offline (on a sample of the dataset) and save
// the result with WriteCentroids; never fit at runtime.
func KMeans(sample [][]float32, k, iters int, seed uint64) ([][]float32, error) {
	if len(sample) < k {
		return nil, fmt.Errorf("placement: %d samples for %d clusters", len(sample), k)
	}
	dim := len(sample[0])
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	// k-means++ seeding.
	cents := [][]float32{clone(sample[r.IntN(len(sample))])}
	d2 := make([]float64, len(sample))
	for i := range d2 {
		d2[i] = math.Inf(1)
	}
	for len(cents) < k {
		var sum float64
		last := cents[len(cents)-1]
		for i, v := range sample {
			d2[i] = min(d2[i], sqdist(v, last))
			sum += d2[i]
		}
		target := r.Float64() * sum
		pick := len(sample) - 1
		for i, d := range d2 {
			if target -= d; target <= 0 {
				pick = i
				break
			}
		}
		cents = append(cents, clone(sample[pick]))
	}

	assign := make([]int, len(sample))
	for it := 0; it < iters; it++ {
		changed := 0
		for i, v := range sample {
			best, bd := 0, math.Inf(1)
			for j, c := range cents {
				if d := sqdist(v, c); d < bd {
					best, bd = j, d
				}
			}
			if assign[i] != best || it == 0 {
				changed++
			}
			assign[i] = best
		}
		sums := make([][]float64, k)
		counts := make([]int, k)
		for j := range sums {
			sums[j] = make([]float64, dim)
		}
		for i, v := range sample {
			counts[assign[i]]++
			for d, x := range v {
				sums[assign[i]][d] += float64(x)
			}
		}
		for j := range cents {
			if counts[j] == 0 {
				cents[j] = clone(sample[r.IntN(len(sample))]) // re-seed an empty cluster
				continue
			}
			for d := range cents[j] {
				cents[j][d] = float32(sums[j][d] / float64(counts[j]))
			}
		}
		if changed == 0 {
			break
		}
	}
	return cents, nil
}

func sqdist(a, b []float32) float64 {
	var s float64
	for i := range a {
		d := float64(a[i] - b[i])
		s += d * d
	}
	return s
}

func clone(v []float32) []float32 { return append([]float32(nil), v...) }
