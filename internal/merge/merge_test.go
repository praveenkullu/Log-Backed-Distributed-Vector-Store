package merge

import (
	"math/rand/v2"
	"slices"
	"testing"
)

func n(id uint64, d float32) Neighbor { return Neighbor{ID: id, Distance: d} }

func ids(ns []Neighbor) []uint64 {
	out := make([]uint64, len(ns))
	for i, x := range ns {
		out[i] = x.ID
	}
	return out
}

func TestTopK(t *testing.T) {
	cases := []struct {
		name  string
		lists [][]Neighbor
		k     int
		want  []uint64
	}{
		{"interleaved", [][]Neighbor{{n(1, 0.1), n(3, 0.3)}, {n(2, 0.2), n(4, 0.4)}}, 3, []uint64{1, 2, 3}},
		{"fewer than k", [][]Neighbor{{n(1, 1)}, {n(2, 2)}}, 10, []uint64{1, 2}},
		{"empty lists", [][]Neighbor{{}, nil, {n(5, 1)}}, 2, []uint64{5}},
		{"all empty", [][]Neighbor{{}, nil}, 3, []uint64{}},
		{"duplicate keeps nearest once", [][]Neighbor{{n(7, 0.5)}, {n(7, 0.2), n(8, 0.3)}}, 3, []uint64{7, 8}},
		{"ties by id", [][]Neighbor{{n(9, 1), n(3, 1)}, {n(5, 1)}}, 3, []uint64{3, 5, 9}},
		{"one list longer than k", [][]Neighbor{{n(1, 1), n(2, 2), n(3, 3), n(4, 4), n(5, 5)}, {n(6, 0)}}, 3, []uint64{6, 1, 2}},
		{"unsorted input", [][]Neighbor{{n(4, 4), n(1, 1)}, {n(3, 3), n(2, 2)}}, 4, []uint64{1, 2, 3, 4}},
		{"k zero", [][]Neighbor{{n(1, 1)}}, 0, []uint64{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ids(TopK(c.lists, c.k)); !slices.Equal(got, c.want) {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestDuplicateDistanceIsTheNearest(t *testing.T) {
	got := TopK([][]Neighbor{{n(7, 0.5)}, {n(7, 0.2)}}, 1)
	if got[0].Distance != 0.2 {
		t.Fatalf("kept distance %v, want 0.2", got[0].Distance)
	}
}

// Property: the merge equals sorting the union, de-duplicated, for random inputs; and the
// result does not depend on list order.
func TestMatchesSortedUnion(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for trial := 0; trial < 500; trial++ {
		var lists [][]Neighbor
		var union []Neighbor
		seen := map[uint64]bool{}
		for l := 0; l < r.IntN(6); l++ {
			var list []Neighbor
			for i := 0; i < r.IntN(20); i++ {
				id := uint64(r.IntN(1000))
				if seen[id] {
					continue // keep ids unique so the union is easy to state
				}
				seen[id] = true
				x := n(id, float32(r.IntN(50)))
				list = append(list, x)
				union = append(union, x)
			}
			lists = append(lists, list)
		}
		k := 1 + r.IntN(15)
		slices.SortFunc(union, func(a, b Neighbor) int {
			if a.Distance != b.Distance {
				if a.Distance < b.Distance {
					return -1
				}
				return 1
			}
			return int(a.ID) - int(b.ID)
		})
		want := ids(union[:min(k, len(union))])
		got := ids(TopK(lists, k))
		slices.Reverse(lists)
		if again := ids(TopK(lists, k)); !slices.Equal(got, want) || !slices.Equal(again, want) {
			t.Fatalf("trial %d: got %v / %v, want %v", trial, got, again, want)
		}
	}
}
