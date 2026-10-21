package main

import (
	"context"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/praveenkullu/vectorstore/internal/consumer"
	"github.com/praveenkullu/vectorstore/internal/index"
	"github.com/praveenkullu/vectorstore/internal/metrics"
)

// shardMetrics are the series M11 and the demo read (names fixed in internal/metrics). Gauges
// over consumer and index state are computed at scrape time, so nothing polls.
type shardMetrics struct {
	searchDuration   prometheus.Histogram
	insertBatch      prometheus.Histogram
	placementVersion prometheus.Gauge
}

func newShardMetrics(reg prometheus.Registerer, c *consumer.Consumer, idx index.Index) *shardMetrics {
	m := &shardMetrics{
		searchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: metrics.ShardSearchDuration, Help: "Shard Search RPC duration.",
			Buckets: prometheus.ExponentialBuckets(50e-6, 2, 16)}),
		insertBatch: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: metrics.ShardInsertBatchDuration, Help: "Time to apply one fetched batch of log records.",
			Buckets: prometheus.ExponentialBuckets(100e-6, 2, 16)}),
		placementVersion: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: metrics.ShardPlacementMapVersion, Help: "Placement map version in force."}),
	}
	stats := func() index.Stats { s, _ := idx.Stats(context.Background()); return s }
	reg.MustRegister(m.searchDuration, m.insertBatch, m.placementVersion,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: metrics.ShardLiveCount, Help: "Live vectors in the index."},
			func() float64 { return float64(stats().Live) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: metrics.ShardTombstonedCount, Help: "Tombstoned vectors holding slots."},
			func() float64 { return float64(stats().Tombstoned) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: metrics.ShardTailBufferDepth, Help: "Records the broker has that are not applied yet."},
			func() float64 { return float64(c.QueueDepth()) }),
		appliedCollector{c},
	)
	return m
}

var appliedDesc = prometheus.NewDesc(metrics.ShardAppliedOffset, "Next offset to apply, per partition.",
	[]string{metrics.LabelPartition}, nil)

type appliedCollector struct{ c *consumer.Consumer }

func (a appliedCollector) Describe(ch chan<- *prometheus.Desc) { ch <- appliedDesc }

func (a appliedCollector) Collect(ch chan<- prometheus.Metric) {
	for p, n := range a.c.AppliedOffsets() {
		ch <- prometheus.MustNewConstMetric(appliedDesc, prometheus.GaugeValue, float64(n), strconv.FormatUint(uint64(p), 10))
	}
}
