// Package backend builds the index.Index selected by VS_INDEX_BACKEND. It is the only package
// outside internal/index's implementations that may name them; services call Open.
package backend

import (
	"context"
	"fmt"

	"github.com/praveenkullu/vectorstore/internal/config"
	"github.com/praveenkullu/vectorstore/internal/index"
	"github.com/praveenkullu/vectorstore/internal/index/fake"
	"github.com/praveenkullu/vectorstore/internal/index/sidecar"
)

// Open returns an empty index. For the sidecar backend it waits for the sidecar as long as ctx
// allows.
func Open(ctx context.Context, cfg config.Config) (index.Index, error) {
	switch cfg.IndexBackend {
	case "fake":
		return fake.New(cfg.IndexDim, fake.Metric(cfg.IndexMetric), cfg.IndexMaxElements)
	case "sidecar":
		return sidecar.Open(ctx, cfg.SidecarAddr, sidecar.Params{
			Dim: cfg.IndexDim, Metric: cfg.IndexMetric, M: cfg.IndexM,
			EfConstruction: cfg.IndexEfConstruction, EfSearch: cfg.IndexEfSearch,
			MaxElements: cfg.IndexMaxElements,
		})
	case "cgo":
		return nil, fmt.Errorf("index backend cgo was not built: see docs/adr/001-ann-binding.md")
	}
	return nil, fmt.Errorf("unknown index backend %q", cfg.IndexBackend)
}
