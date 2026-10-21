// Command router is the query entry point (M5): it fans a query out to the shards that own the
// partitions it needs, fails over between replicas, merges the top-k, and reports what it did
// not see (coverage, missing_partitions, degraded). It also serves the Admin service.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/praveenkullu/vectorstore/internal/config"
	"github.com/praveenkullu/vectorstore/internal/metrics"
	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(2)
	}
	var lvl slog.Level
	lvl.UnmarshalText([]byte(cfg.LogLevel))
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})).With("service", "router")
	if err := run(cfg, logger); err != nil {
		logger.Error("router stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	_, port, err := net.SplitHostPort(cfg.RouterAddr)
	if err != nil {
		return fmt.Errorf("VS_ROUTER_ADDR %q: %w", cfg.RouterAddr, err)
	}
	var cents [][]float32
	if cfg.PlacementMode == placement.ModeCentroid {
		if cents, err = placement.ReadCentroids(cfg.CentroidsPath); err != nil {
			return err
		}
	}
	// Version 1 is the same map every shard starts from, so nothing needs pushing at startup.
	rm, err := newRoutedMap(placement.Initial(cfg.PlacementMode, uint32(cfg.Partitions), uint32(cfg.ShardCount), cents), cfg.IndexMetric)
	if err != nil {
		return err
	}
	// Reconnect quickly once a restarted shard is back (gRPC's default backoff cap is 120 s,
	// which would hide recovery from F3/F4). The cap is tied to the fan-out timeout.
	bo := backoff.DefaultConfig
	bo.MaxDelay = 2 * cfg.RouterFanoutTimeout
	rt, err := newRouter(cfg, rm, logger, func(addr string) (pb.ShardClient, error) {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: bo, MinConnectTimeout: cfg.RouterFanoutTimeout}))
		if err != nil {
			return nil, err
		}
		return pb.NewShardClient(conn), nil
	})
	if err != nil {
		return err
	}
	if err := metrics.Serve(ctx, cfg.MetricsAddr, metrics.NewRegistry()); err != nil {
		return err
	}
	gs := grpc.NewServer()
	pb.RegisterRouterServer(gs, rt)
	pb.RegisterAdminServer(gs, rt)
	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return err
	}
	go func() { <-ctx.Done(); gs.GracefulStop() }()
	logger.Info("serving", "port", port, "mode", cfg.PlacementMode, "shards", cfg.ShardCount, "rf", cfg.ReplicationFactor)
	return gs.Serve(lis)
}

// newRouter builds the replica table shard-{i} -> [shard-{i}-r0 ...] using dial for each
// address from VS_SHARD_ADDR_TEMPLATE. Tests pass a dial that returns fake shards.
func newRouter(cfg config.Config, rm *routedMap, logger *slog.Logger, dial func(addr string) (pb.ShardClient, error)) (*router, error) {
	rt := &router{
		dim: cfg.IndexDim, efSearch: cfg.IndexEfSearch, probe: cfg.RouterProbe,
		timeout: cfg.RouterFanoutTimeout, minCoverage: cfg.RouterMinCoverage,
		replicaSelect: cfg.ReplicaSelect, replicas: map[string][]*replica{}, log: logger,
		rr: map[string]*atomic.Uint64{},
	}
	rt.pmap.Store(rm)
	for i := 0; i < cfg.ShardCount; i++ {
		shard := placement.ShardName(uint32(i))
		rt.rr[shard] = new(atomic.Uint64)
		for j := 0; j < cfg.ReplicationFactor; j++ {
			addr := fmt.Sprintf(cfg.ShardAddrTemplate, i, j)
			c, err := dial(addr)
			if err != nil {
				return nil, fmt.Errorf("dial %s: %w", addr, err)
			}
			rt.replicas[shard] = append(rt.replicas[shard], &replica{name: fmt.Sprintf("%s-r%d", shard, j), client: c})
		}
	}
	return rt, nil
}
