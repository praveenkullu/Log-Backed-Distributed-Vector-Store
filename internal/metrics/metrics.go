// Package metrics serves Prometheus metrics on VS_METRICS_ADDR and fixes the metric names that
// M11 and the demo read. Services register their own collectors on Registry using these names;
// a metric that is not named here is not part of any contract.
package metrics

import (
	"context"
	"net"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Shard metrics (docs/modules/M04-shard.md). Duration histograms are in seconds.
const (
	ShardAppliedOffset       = "vs_shard_applied_offset" // gauge, label "partition"
	ShardLiveCount           = "vs_shard_live_count"
	ShardTombstonedCount     = "vs_shard_tombstoned_count"
	ShardTailBufferDepth     = "vs_shard_tail_buffer_depth"
	ShardSearchDuration      = "vs_shard_search_duration_seconds"
	ShardInsertBatchDuration = "vs_shard_insert_batch_duration_seconds"
	ShardPlacementMapVersion = "vs_shard_placement_map_version"
	LabelPartition           = "partition"
)

// NewRegistry returns a registry with the Go runtime and process collectors already registered.
func NewRegistry() *prometheus.Registry {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return r
}

// Serve exposes reg at /metrics on addr (VS_METRICS_ADDR) until ctx is cancelled. It returns
// once the listener is bound, so a bad address fails at startup rather than silently.
func Serve(ctx context.Context, addr string, reg *prometheus.Registry) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
	// No server timeouts: the contract has no key for them (rule: no hardcoded timeouts), and
	// this endpoint is only scraped inside the cluster network.
	srv := &http.Server{Handler: mux}
	go func() {
		<-ctx.Done()
		srv.Close()
	}()
	// Serve on a bound listener returns only when the server is closed.
	go srv.Serve(ln)
	return nil
}
