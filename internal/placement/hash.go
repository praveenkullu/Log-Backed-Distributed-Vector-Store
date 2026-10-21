package placement

import (
	"hash/fnv"
	"strconv"
)

// Hash places by FNV-1a 64 of the UTF-8 bytes of namespace + "|" + decimal id, mod P.
//
// The hash must be stable and seed-free: Go's hash/maphash is seeded per process, so two shards
// (or the producer and a shard, or the Python driver) would scatter the same id to different
// partitions. FNV-1a is trivial to reproduce in Python for the evaluation harness.
type Hash struct{ p uint32 }

func NewHash(partitions uint32) *Hash { return &Hash{p: partitions} }

func (h *Hash) Partition(namespace string, id uint64, _ []float32) uint32 {
	f := fnv.New64a()
	f.Write([]byte(namespace))
	f.Write([]byte{'|'})
	f.Write(strconv.AppendUint(nil, id, 10))
	return uint32(f.Sum64() % uint64(h.p))
}

func (h *Hash) Mode() string          { return ModeHash }
func (h *Hash) NumPartitions() uint32 { return h.p }
