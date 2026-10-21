package placement

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/praveenkullu/vectorstore/internal/config"
)

// Golden values pin the hash across processes, runs and languages: the Python driver's
// placement test asserts the same table.
var hashGolden = []struct {
	ns   string
	id   uint64
	want uint32
}{
	{"default", 0, 34},
	{"default", 1, 21},
	{"default", 123456789, 29},
	{"tenant-b", 42, 28},
	{"", 18446744073709551615, 50},
}

func TestHashGolden(t *testing.T) {
	h := NewHash(64)
	for _, g := range hashGolden {
		if got := h.Partition(g.ns, g.id, nil); got != g.want {
			t.Errorf("Partition(%q, %d) = %d, want %d", g.ns, g.id, got, g.want)
		}
	}
}

func TestHashBalance(t *testing.T) {
	const n, p = 1_000_000, 64
	h := NewHash(p)
	counts := make([]int, p)
	for id := uint64(0); id < n; id++ {
		counts[h.Partition("default", id, nil)]++
	}
	want := float64(n) / p
	for i, c := range counts {
		if dev := (float64(c) - want) / want; dev > 0.05 || dev < -0.05 {
			t.Errorf("partition %d holds %d, %.1f%% off uniform", i, c, 100*dev)
		}
	}
}

func randVecs(seed uint64, n, dim int) [][]float32 {
	r := rand.New(rand.NewPCG(seed, seed))
	out := make([][]float32, n)
	for i := range out {
		out[i] = make([]float32, dim)
		for j := range out[i] {
			out[i][j] = r.Float32()*2 - 1
		}
	}
	return out
}

func TestCentroidMatchesBruteForce(t *testing.T) {
	cents := randVecs(1, 64, 8)
	for _, metric := range []string{"l2", "ip", "cosine"} {
		c, err := NewCentroid(cents, metric)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range randVecs(2, 2000, 8) {
			got := c.Partition("ignored", 0, v)
			if got >= 64 {
				t.Fatalf("%s: partition %d out of range", metric, got)
			}
			best, bs := 0, 0.0
			for i, cen := range cents {
				var s float64
				switch metric {
				case "l2":
					s = -sqdist(v, cen)
				case "ip":
					s = dot(v, cen)
				case "cosine":
					s = dot(v, cen) / (sqrtf(dot(v, v)) * sqrtf(dot(cen, cen)))
				}
				if i == 0 || s > bs {
					best, bs = i, s
				}
			}
			if int(got) != best {
				t.Fatalf("%s: got partition %d, brute force says %d", metric, got, best)
			}
		}
	}
}

func sqrtf(x float64) float64 {
	z := x
	for range 50 {
		if z == 0 {
			return 0
		}
		z = (z + x/z) / 2
	}
	return z
}

func TestCentroidsFileRoundTrip(t *testing.T) {
	cents := randVecs(3, 64, 16)
	path := filepath.Join(t.TempDir(), "centroids.bin")
	var buf bytes.Buffer
	if err := WriteCentroids(&buf, cents); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(path, buf.Bytes(), 0o644)
	got, err := ReadCentroids(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 64 || len(got[0]) != 16 || got[63][15] != cents[63][15] {
		t.Fatal("centroids changed in the round trip")
	}
	os.WriteFile(path, append(buf.Bytes(), 0), 0o644)
	if _, err := ReadCentroids(path); err == nil {
		t.Fatal("trailing bytes must be rejected")
	}
}

func TestNewFromConfig(t *testing.T) {
	cfg, err := config.LoadFrom(nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := New(cfg)
	if err != nil || p.Mode() != "hash" || p.NumPartitions() != 64 {
		t.Fatalf("hash placer: %v %v", p, err)
	}
	path := filepath.Join(t.TempDir(), "c.bin")
	var buf bytes.Buffer
	WriteCentroids(&buf, randVecs(4, 64, 128))
	os.WriteFile(path, buf.Bytes(), 0o644)
	cfg, _ = config.LoadFrom([]string{"VS_PLACEMENT_MODE=centroid", "VS_CENTROIDS_PATH=" + path})
	if p, err := New(cfg); err != nil || p.Mode() != "centroid" {
		t.Fatalf("centroid placer: %v %v", p, err)
	}
	cfg, _ = config.LoadFrom([]string{"VS_PLACEMENT_MODE=centroid", "VS_CENTROIDS_PATH=" + path, "VS_PARTITIONS=32"})
	if _, err := New(cfg); err == nil {
		t.Fatal("64 centroids with VS_PARTITIONS=32 must be rejected")
	}
}

func TestKMeansFindsSeparatedClusters(t *testing.T) {
	// 8 tight clusters far apart: k-means must give each its own centroid.
	r := rand.New(rand.NewPCG(5, 5))
	var sample [][]float32
	for c := 0; c < 8; c++ {
		for i := 0; i < 100; i++ {
			sample = append(sample, []float32{float32(c*100) + r.Float32(), r.Float32()})
		}
	}
	cents, err := KMeans(sample, 8, 50, 7)
	if err != nil {
		t.Fatal(err)
	}
	pl, _ := NewCentroid(cents, "l2")
	seen := map[uint32]bool{}
	for c := 0; c < 8; c++ {
		first := pl.Partition("", 0, sample[c*100])
		for i := 0; i < 100; i++ {
			if pl.Partition("", 0, sample[c*100+i]) != first {
				t.Fatalf("cluster %d split across partitions", c)
			}
		}
		seen[first] = true
	}
	if len(seen) != 8 {
		t.Fatalf("clusters share centroids: %v", seen)
	}
	again, _ := KMeans(sample, 8, 50, 7)
	for i := range cents {
		for j := range cents[i] {
			if cents[i][j] != again[i][j] {
				t.Fatal("KMeans is not deterministic for a fixed seed")
			}
		}
	}
}

func TestWithMoveIsCopyOnWrite(t *testing.T) {
	m := Initial("hash", 64, 4, nil)
	n := m.WithMove(5, "shard-3")
	if m.Version != 1 || n.Version != 2 {
		t.Fatalf("versions: %d -> %d", m.Version, n.Version)
	}
	if m.ByPartition[5] != "shard-1" || n.ByPartition[5] != "shard-3" {
		t.Fatalf("move: original %s, copy %s", m.ByPartition[5], n.ByPartition[5])
	}
	diff := 0
	for p := range m.ByPartition {
		if m.ByPartition[p] != n.ByPartition[p] {
			diff++
		}
	}
	if diff != 1 {
		t.Fatalf("WithMove changed %d entries", diff)
	}
}

func TestMovesKeepCoverage(t *testing.T) {
	r := rand.New(rand.NewPCG(6, 6))
	m := Initial("hash", 64, 4, nil)
	for i := 0; i < 1000; i++ {
		prev := m.Version
		m = m.WithMove(uint32(r.IntN(64)), ShardName(uint32(r.IntN(4))))
		if m.Version != prev+1 {
			t.Fatal("version not monotonic")
		}
	}
	count := 0
	for _, s := range m.Shards() {
		count += len(m.PartitionsFor(s))
	}
	if count != 64 || len(m.ByPartition) != 64 {
		t.Fatalf("partitions no longer cover [0,64) exactly once: %d", count)
	}
}

func TestInitialAndLookups(t *testing.T) {
	m := Initial("hash", 64, 4, nil)
	if s, ok := m.ShardFor(6); !ok || s != "shard-2" {
		t.Fatalf("ShardFor(6) = %s %v", s, ok)
	}
	if ps := m.PartitionsFor("shard-0"); len(ps) != 16 || ps[0] != 0 || ps[1] != 4 {
		t.Fatalf("PartitionsFor = %v", ps)
	}
}

func TestProtoRoundTrip(t *testing.T) {
	m := Initial("centroid", 64, 4, randVecs(8, 64, 4)).WithMove(3, "shard-0")
	back, err := FromProto(m.ToProto())
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(m.ToProto(), back.ToProto()) {
		t.Fatal("ToProto -> FromProto is not the identity")
	}
	if back.Centroids[17][2] != m.Centroids[17][2] {
		t.Fatal("centroids reordered")
	}
}

func TestNearestStartsWithPartition(t *testing.T) {
	c, _ := NewCentroid(randVecs(10, 64, 8), "l2")
	for _, v := range randVecs(11, 200, 8) {
		near := c.Nearest(v, 5)
		if len(near) != 5 || near[0] != c.Partition("", 0, v) {
			t.Fatalf("Nearest %v does not start with Partition %d", near, c.Partition("", 0, v))
		}
		if d0, d4 := sqdist(v, c.centroids[near[0]]), sqdist(v, c.centroids[near[4]]); d0 > d4 {
			t.Fatal("Nearest is not sorted")
		}
	}
	if len(c.Nearest(randVecs(12, 1, 8)[0], 100)) != 64 {
		t.Fatal("n larger than P must return all partitions")
	}
}
