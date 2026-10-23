package main

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/praveenkullu/vectorstore/internal/merge"
	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// router implements the Router and Admin services (M5). Queries are routed, never placed:
// the router reads the placement map but never computes a vector's partition.
type router struct {
	pb.UnimplementedRouterServer
	pb.UnimplementedAdminServer

	dim           int
	efSearch      int
	probe         int           // VS_ROUTER_PROBE, centroid mode only
	timeout       time.Duration // VS_ROUTER_FANOUT_TIMEOUT_MS, per replica attempt
	minCoverage   float64       // VS_ROUTER_MIN_COVERAGE
	replicaSelect string        // VS_REPLICA_SELECT
	replicas      map[string][]*replica
	log           *slog.Logger

	rr    map[string]*atomic.Uint64 // per shard, for round_robin
	mapMu sync.Mutex                // serialises MovePartition
	pmap  atomic.Pointer[routedMap]
}

// routedMap is a placement map plus what routing needs from it, built once per version.
type routedMap struct {
	*placement.PlacementMap
	centroids *placement.Centroid // nil in hash mode
	all       []uint32
	metric    string
}

func newRoutedMap(m *placement.PlacementMap, metric string) (*routedMap, error) {
	rm := &routedMap{PlacementMap: m, metric: metric, all: slices.Sorted(maps.Keys(m.ByPartition))}
	if m.Mode == placement.ModeCentroid {
		c, err := placement.NewCentroid(m.Centroids, metric)
		if err != nil {
			return nil, err
		}
		rm.centroids = c
	}
	return rm, nil
}

// partitionsFor is every partition in hash mode, and the probe nearest in centroid mode.
func (rm *routedMap) partitionsFor(query []float32, probe int) []uint32 {
	if rm.centroids == nil {
		return rm.all
	}
	return rm.centroids.Nearest(query, probe)
}

func (rt *router) Health(context.Context, *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: pb.HealthResponse_SERVING, ServiceId: "router",
		Detail: fmt.Sprintf("placement map v%d", rt.pmap.Load().Version)}, nil
}

func (rt *router) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	if req.K == 0 {
		return nil, status.Error(codes.InvalidArgument, "k must be positive")
	}
	if len(req.Query) != rt.dim {
		return nil, status.Errorf(codes.InvalidArgument, "query has dim %d, want %d", len(req.Query), rt.dim)
	}
	if req.MinCoverage < 0 || req.MinCoverage > 1 {
		return nil, status.Errorf(codes.InvalidArgument, "min_coverage %v outside [0, 1]", req.MinCoverage)
	}
	if req.EfSearch == 0 {
		req.EfSearch = uint32(rt.efSearch)
	}
	rm := rt.pmap.Load()

	byShard := map[string][]uint32{}
	for _, p := range rm.partitionsFor(req.Query, rt.probe) {
		s, ok := rm.ShardFor(p)
		if !ok {
			return nil, status.Errorf(codes.Internal, "placement map v%d has no owner for partition %d", rm.Version, p)
		}
		byShard[s] = append(byShard[s], p)
	}
	shards := slices.Sorted(maps.Keys(byShard))
	results := make([]shardResult, len(shards))
	var wg sync.WaitGroup
	for i, s := range shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = rt.queryShard(ctx, s, byShard[s], req)
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}

	cov := computeCoverage(shards, byShard, results)
	if cov.stale {
		return nil, status.Errorf(codes.Unavailable, "no replica of %s has applied offset %d", cov.staleShard, req.MinOffset)
	}
	if err := rt.enforce(cov, req.MinCoverage); err != nil {
		return nil, err
	}
	lists := make([][]merge.Neighbor, 0, len(results))
	for _, r := range results {
		lists = append(lists, r.neighbors)
	}
	resp := &pb.SearchResponse{
		Coverage:            float32(cov.coverage),
		MissingPartitions:   cov.missing,
		Degraded:            cov.coverage < 1,
		ShardsTouched:       uint32(len(shards)),
		PlacementMapVersion: rm.Version,
	}
	for _, n := range merge.TopK(lists, int(req.K)) {
		resp.Neighbors = append(resp.Neighbors, &pb.Neighbor{Id: n.ID, Distance: n.Distance, Partition: n.Partition})
	}
	return resp, nil
}
