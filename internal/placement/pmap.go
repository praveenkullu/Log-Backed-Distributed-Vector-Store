package placement

import (
	"fmt"
	"maps"
	"slices"
	"strconv"

	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// PlacementMap is the versioned partition -> shard assignment. It is never mutated after
// construction: WithMove returns a copy, so a map handed to another goroutine stays valid.
type PlacementMap struct {
	Version     uint32
	Mode        string
	ByPartition map[uint32]string // partition -> "shard-0"
	Centroids   [][]float32       // centroid mode only; index == partition
}

// Initial assigns partition p to shard p mod N, at version 1.
func Initial(mode string, partitions, shards uint32, centroids [][]float32) *PlacementMap {
	m := &PlacementMap{Version: 1, Mode: mode, ByPartition: make(map[uint32]string, partitions), Centroids: centroids}
	for p := uint32(0); p < partitions; p++ {
		m.ByPartition[p] = ShardName(p % shards)
	}
	return m
}

// ShardName is "shard-{i}" (Contract 4).
func ShardName(i uint32) string { return "shard-" + strconv.FormatUint(uint64(i), 10) }

func (m *PlacementMap) ShardFor(partition uint32) (string, bool) {
	s, ok := m.ByPartition[partition]
	return s, ok
}

// PartitionsFor returns the partitions assigned to shard, sorted.
func (m *PlacementMap) PartitionsFor(shard string) []uint32 {
	var out []uint32
	for p, s := range m.ByPartition {
		if s == shard {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// Shards returns the distinct shard ids in the map, sorted.
func (m *PlacementMap) Shards() []string {
	set := map[string]bool{}
	for _, s := range m.ByPartition {
		set[s] = true
	}
	return slices.Sorted(maps.Keys(set))
}

// WithMove returns a copy with one partition reassigned and Version+1. Never mutates in place.
func (m *PlacementMap) WithMove(partition uint32, toShard string) *PlacementMap {
	n := &PlacementMap{Version: m.Version + 1, Mode: m.Mode, ByPartition: maps.Clone(m.ByPartition), Centroids: m.Centroids}
	n.ByPartition[partition] = toShard
	return n
}

func (m *PlacementMap) ToProto() *pb.PlacementMap {
	out := &pb.PlacementMap{Version: m.Version, Mode: m.Mode, PartitionToShard: maps.Clone(m.ByPartition)}
	for i, c := range m.Centroids {
		out.Centroids = append(out.Centroids, &pb.Centroid{Partition: uint32(i), Values: slices.Clone(c)})
	}
	return out
}

func FromProto(p *pb.PlacementMap) (*PlacementMap, error) {
	m := &PlacementMap{Version: p.Version, Mode: p.Mode, ByPartition: maps.Clone(p.PartitionToShard)}
	if m.ByPartition == nil {
		m.ByPartition = map[uint32]string{}
	}
	if len(p.Centroids) > 0 {
		m.Centroids = make([][]float32, len(p.Centroids))
		for _, c := range p.Centroids {
			if int(c.Partition) >= len(p.Centroids) || m.Centroids[c.Partition] != nil {
				return nil, fmt.Errorf("placement: centroids are not a permutation of 0..%d", len(p.Centroids)-1)
			}
			m.Centroids[c.Partition] = slices.Clone(c.Values)
		}
	}
	return m, nil
}
