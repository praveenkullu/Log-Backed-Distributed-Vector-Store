// Package merge is the router's k-way top-k merge (M5). Pure: no I/O, no gRPC.
package merge

import (
	"cmp"
	"slices"
)

type Neighbor struct {
	ID        uint64
	Distance  float32
	Partition uint32
}

// TopK merges result lists (each in any order) into the k nearest neighbours overall, nearest
// first. An id that appears more than once (two replicas or shards both answering for it) is
// kept once, at its nearest distance. Ties in distance are broken by ascending id, then
// partition, so the result is deterministic regardless of which shard answered first.
func TopK(lists [][]Neighbor, k int) []Neighbor {
	if k <= 0 {
		return nil
	}
	best := map[uint64]Neighbor{}
	for _, l := range lists {
		for _, n := range l {
			if cur, ok := best[n.ID]; !ok || less(n, cur) {
				best[n.ID] = n
			}
		}
	}
	out := make([]Neighbor, 0, len(best))
	for _, n := range best {
		out = append(out, n)
	}
	slices.SortFunc(out, func(a, b Neighbor) int {
		return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.ID, b.ID), cmp.Compare(a.Partition, b.Partition))
	})
	if len(out) > k {
		out = out[:k]
	}
	return out
}

func less(a, b Neighbor) bool {
	if a.Distance != b.Distance {
		return a.Distance < b.Distance
	}
	return a.Partition < b.Partition
}
