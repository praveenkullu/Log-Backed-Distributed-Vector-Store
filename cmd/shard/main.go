// Command shard is one shard replica, shard-{i}-r{j} (M4). It consumes its owned partitions of
// the log into the index, serves the Shard gRPC service, and recovers on start by checkpoint +
// tail (or full replay when VS_CHECKPOINT_INTERVAL_SEC is 0).
//
// It exits non-zero when applying the log fails (for example ErrAtCapacity, or the sidecar
// losing its index): a replica never keeps serving from an index it cannot keep up to date.
// The orchestrator restarts it and it recovers.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/praveenkullu/vectorstore/internal/config"
	"github.com/praveenkullu/vectorstore/internal/consumer"
	"github.com/praveenkullu/vectorstore/internal/index/backend"
	"github.com/praveenkullu/vectorstore/internal/metrics"
	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

func main() {
	cfg, err := config.Load()
	if err == nil {
		err = cfg.RequireShard()
	}
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(2)
	}
	logger := newLogger(cfg.LogLevel).With("replica", cfg.ReplicaName())
	if err := run(cfg, logger); err != nil {
		logger.Error("shard stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shardIdx, _ := strconv.Atoi(strings.TrimPrefix(cfg.ShardID, "shard-"))
	listenAddr, err := listenAddress(cfg.ShardAddrTemplate, shardIdx, cfg.ReplicaID)
	if err != nil {
		return err
	}
	pmap, err := initialMap(cfg)
	if err != nil {
		return err
	}

	logger.Info("opening index", "backend", cfg.IndexBackend, "sidecar", cfg.SidecarAddr)
	idx, err := backend.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer idx.Close()

	src, err := consumer.NewKafkaSource(cfg.LogBrokers, cfg.LogTopic, cfg.ReplicaName(), cfg.ConsumerFetchMax)
	if err != nil {
		return err
	}
	defer src.Close()
	var cps *consumer.Checkpoints
	if cfg.CheckpointInterval > 0 {
		cps = consumer.NewCheckpoints(cfg.CheckpointDir, cfg.ReplicaName())
	}
	var m *shardMetrics
	cons, err := consumer.New(src, idx, consumer.Options{
		Partitions:         pmap.PartitionsFor(cfg.ShardID),
		BatchSize:          cfg.InsertBatchSize,
		CheckpointInterval: cfg.CheckpointInterval,
		Checkpoints:        cps,
		Logger:             logger,
		ObserveApply:       func(d time.Duration) { m.insertBatch.Observe(d.Seconds()) },
	})
	if err != nil {
		return err
	}
	reg := metrics.NewRegistry()
	m = newShardMetrics(reg, cons, idx)
	m.placementVersion.Set(float64(pmap.Version))
	if err := metrics.Serve(ctx, cfg.MetricsAddr, reg); err != nil {
		return fmt.Errorf("metrics on %s: %w", cfg.MetricsAddr, err)
	}

	srv := &server{shardID: cfg.ShardID, replica: cfg.ReplicaName(), dim: cfg.IndexDim, efSearch: cfg.IndexEfSearch,
		idx: idx, cons: cons, metrics: m, log: logger}
	srv.pmap.Store(pmap)
	gs := grpc.NewServer()
	pb.RegisterShardServer(gs, srv)
	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return err
	}
	go gs.Serve(lis) // Health answers NOT_SERVING until recovery is prepared
	defer gs.GracefulStop()

	info, err := cons.Recover(ctx, consumer.ModeFor(cfg.CheckpointInterval))
	if err != nil {
		return fmt.Errorf("recover: %w", err)
	}
	srv.recovered.Store(true)
	logger.Info("serving", "addr", listenAddr, "recovery", info.Mode, "owned", cons.Owned())

	runErr := cons.Run(ctx) // returns nil on shutdown, an error if applying failed
	if runErr != nil {
		return runErr
	}
	logger.Info("shutting down")
	if cps != nil {
		// Best effort, so the next start replays a shorter tail. The orchestrator's stop grace
		// period bounds it; a kill -9 in the middle leaves only a temp directory (M3).
		if _, _, err := cons.Checkpoint(context.Background()); err != nil {
			logger.Warn("shutdown checkpoint failed", "err", err)
		}
	}
	return nil
}

// listenAddress takes the port from this replica's own address under VS_SHARD_ADDR_TEMPLATE,
// so the router and the shard agree on it.
func listenAddress(template string, shard, replica int) (string, error) {
	_, port, err := net.SplitHostPort(fmt.Sprintf(template, shard, replica))
	if err != nil {
		return "", fmt.Errorf("VS_SHARD_ADDR_TEMPLATE %q: %w", template, err)
	}
	return ":" + port, nil
}

// initialMap is version 1: partition p on shard p mod N. The router starts from the same map
// and pushes later versions with SetPlacementMap.
func initialMap(cfg config.Config) (*placement.PlacementMap, error) {
	var cents [][]float32
	if cfg.PlacementMode == placement.ModeCentroid {
		var err error
		if cents, err = placement.ReadCentroids(cfg.CentroidsPath); err != nil {
			return nil, err
		}
	}
	return placement.Initial(cfg.PlacementMode, uint32(cfg.Partitions), uint32(cfg.ShardCount), cents), nil
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	l.UnmarshalText([]byte(level))
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}
