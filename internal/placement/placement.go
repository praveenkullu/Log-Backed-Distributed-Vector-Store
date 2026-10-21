// Package placement decides which of the P virtual partitions a vector belongs to (hash or
// centroid mode) and holds the versioned partition -> shard map (M2). It performs no I/O apart
// from reading a centroids file, and talks to nothing.
package placement

import (
	"fmt"

	"github.com/praveenkullu/vectorstore/internal/config"
)

type Placer interface {
	// Partition returns the virtual partition for a vector. Hash mode ignores vec;
	// centroid mode ignores namespace and id.
	Partition(namespace string, id uint64, vec []float32) uint32
	Mode() string          // "hash" | "centroid"
	NumPartitions() uint32 // P, from VS_PARTITIONS
}

const (
	ModeHash     = "hash"
	ModeCentroid = "centroid"
)

// New builds the Placer selected by VS_PLACEMENT_MODE. Centroid mode loads VS_CENTROIDS_PATH,
// which must hold exactly VS_PARTITIONS centroids of dimension VS_INDEX_DIM.
func New(cfg config.Config) (Placer, error) {
	p := uint32(cfg.Partitions)
	switch cfg.PlacementMode {
	case ModeHash:
		return NewHash(p), nil
	case ModeCentroid:
		cs, err := ReadCentroids(cfg.CentroidsPath)
		if err != nil {
			return nil, err
		}
		if len(cs) != int(p) {
			return nil, fmt.Errorf("placement: %s has %d centroids, VS_PARTITIONS is %d", cfg.CentroidsPath, len(cs), p)
		}
		if len(cs[0]) != cfg.IndexDim {
			return nil, fmt.Errorf("placement: centroids have dim %d, VS_INDEX_DIM is %d", len(cs[0]), cfg.IndexDim)
		}
		return NewCentroid(cs, cfg.IndexMetric)
	}
	return nil, fmt.Errorf("placement: unknown mode %q", cfg.PlacementMode)
}
