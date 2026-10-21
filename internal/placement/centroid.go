package placement

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
)

// Centroid places a vector in the partition of its nearest centroid, under the same metric as
// the index (VS_INDEX_METRIC). Centroids are fitted offline and loaded at startup, never fitted
// at runtime, so every process agrees on a vector's partition.
//
// Expect hotspots: when the runbook feeds one cluster at a time, one partition takes most of
// the inserts. That is a result for F4/F5, not a bug; do not fall back to hash.
type Centroid struct {
	centroids [][]float32
	metric    string
	norms     []float64 // cosine only
}

func NewCentroid(centroids [][]float32, metric string) (*Centroid, error) {
	if len(centroids) == 0 {
		return nil, fmt.Errorf("placement: no centroids")
	}
	dim := len(centroids[0])
	for i, c := range centroids {
		if len(c) != dim {
			return nil, fmt.Errorf("placement: centroid %d has dim %d, want %d", i, len(c), dim)
		}
	}
	c := &Centroid{centroids: centroids, metric: metric}
	switch metric {
	case "l2", "ip":
	case "cosine":
		for _, v := range centroids {
			c.norms = append(c.norms, math.Sqrt(dot(v, v)))
		}
	default:
		return nil, fmt.Errorf("placement: unknown metric %q", metric)
	}
	return c, nil
}

// Partition returns the nearest centroid's index; ties go to the lower index.
func (c *Centroid) Partition(_ string, _ uint64, vec []float32) uint32 {
	best, bestScore := 0, math.Inf(1)
	for i := range c.centroids {
		if s := c.score(i, vec); s < bestScore {
			best, bestScore = i, s
		}
	}
	return uint32(best)
}

// Nearest returns the n partitions whose centroids are nearest vec, nearest first (ties to the
// lower index). The router uses it to pick which partitions a query probes.
func (c *Centroid) Nearest(vec []float32, n int) []uint32 {
	idx := make([]int, len(c.centroids))
	scores := make([]float64, len(c.centroids))
	for i := range idx {
		idx[i], scores[i] = i, c.score(i, vec)
	}
	slices.SortStableFunc(idx, func(a, b int) int { return cmp.Compare(scores[a], scores[b]) })
	out := make([]uint32, min(n, len(idx)))
	for i := range out {
		out[i] = uint32(idx[i])
	}
	return out
}

// score is lower for nearer centroids.
func (c *Centroid) score(i int, vec []float32) float64 {
	cen := c.centroids[i]
	switch c.metric {
	case "ip":
		return -dot(vec, cen)
	case "cosine":
		if c.norms[i] == 0 {
			return 0
		}
		return -dot(vec, cen) / c.norms[i] // |vec| is the same for every centroid
	}
	var s float64
	for j := range cen {
		d := float64(vec[j] - cen[j])
		s += d * d
	}
	return s
}

func (c *Centroid) Mode() string           { return ModeCentroid }
func (c *Centroid) NumPartitions() uint32  { return uint32(len(c.centroids)) }
func (c *Centroid) Centroids() [][]float32 { return c.centroids }

func dot(a, b []float32) float64 {
	var s float64
	for i := range a {
		s += float64(a[i]) * float64(b[i])
	}
	return s
}

// Centroids file format (VS_CENTROIDS_PATH), little-endian:
//
//	uint32 count, uint32 dim, then count*dim float32 values, row-major.
//
// numpy writes it with: np.array([k, d], '<u4').tofile(f); centroids.astype('<f4').tofile(f)

func ReadCentroids(path string) ([][]float32, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("placement: centroids: %w", err)
	}
	defer f.Close()
	var hdr [2]uint32
	if err := binary.Read(f, binary.LittleEndian, &hdr); err != nil {
		return nil, fmt.Errorf("placement: centroids header: %w", err)
	}
	k, d := int(hdr[0]), int(hdr[1])
	if k == 0 || d == 0 || k > 1<<20 || d > 1<<16 {
		return nil, fmt.Errorf("placement: implausible centroids header %d x %d", k, d)
	}
	flat := make([]float32, k*d)
	if err := binary.Read(f, binary.LittleEndian, flat); err != nil {
		return nil, fmt.Errorf("placement: centroids body: %w", err)
	}
	if n, _ := f.Read(make([]byte, 1)); n != 0 {
		return nil, fmt.Errorf("placement: trailing bytes after %d x %d centroids", k, d)
	}
	out := make([][]float32, k)
	for i := range out {
		out[i] = flat[i*d : (i+1)*d : (i+1)*d]
	}
	return out, nil
}

func WriteCentroids(w io.Writer, centroids [][]float32) error {
	if len(centroids) == 0 {
		return fmt.Errorf("placement: no centroids to write")
	}
	if err := binary.Write(w, binary.LittleEndian, [2]uint32{uint32(len(centroids)), uint32(len(centroids[0]))}); err != nil {
		return err
	}
	for _, c := range centroids {
		if err := binary.Write(w, binary.LittleEndian, c); err != nil {
			return err
		}
	}
	return nil
}
