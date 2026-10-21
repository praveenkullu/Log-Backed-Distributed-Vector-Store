package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

func (rt *router) GetPlacementMap(context.Context, *pb.GetPlacementMapRequest) (*pb.PlacementMap, error) {
	return rt.pmap.Load().ToProto(), nil
}

// MovePartition reassigns one partition (F6). Order: push the new map to the new owner first,
// so it starts replaying the partition; then route by it; then push it to every other shard so
// the old owner stops serving. Recall dips while the new owner replays: that dip is what F6
// measures, so nothing here hides it.
func (rt *router) MovePartition(ctx context.Context, req *pb.MovePartitionRequest) (*pb.MovePartitionResponse, error) {
	rt.mapMu.Lock()
	defer rt.mapMu.Unlock()
	cur := rt.pmap.Load()
	from, ok := cur.ShardFor(req.Partition)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "no partition %d", req.Partition)
	}
	if _, ok := rt.replicas[req.ToShard]; !ok {
		return nil, status.Errorf(codes.InvalidArgument, "no shard %q", req.ToShard)
	}
	if from == req.ToShard {
		return &pb.MovePartitionResponse{NewVersion: cur.Version, FromShard: from}, nil
	}
	next, err := newRoutedMap(cur.WithMove(req.Partition, req.ToShard), cur.metric)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	if err := rt.push(ctx, next.PlacementMap, []string{req.ToShard}); err != nil {
		return nil, status.Errorf(codes.Unavailable, "new owner: %v", err)
	}
	rt.pmap.Store(next)
	var others []string
	for s := range rt.replicas {
		if s != req.ToShard {
			others = append(others, s)
		}
	}
	if err := rt.push(ctx, next.PlacementMap, others); err != nil {
		// The router already routes by the new map; a shard that missed it is told by its
		// INVALID_ARGUMENT on the next query that names a partition it lost.
		rt.log.Warn("placement map not pushed to every shard", "version", next.Version, "err", err)
	}
	rt.log.Info("partition moved", "partition", req.Partition, "from", from, "to", req.ToShard, "version", next.Version)
	return &pb.MovePartitionResponse{NewVersion: next.Version, FromShard: from}, nil
}

// push sends m to every replica of the given shards, each within the fan-out timeout.
func (rt *router) push(ctx context.Context, m *placement.PlacementMap, shards []string) error {
	pm := m.ToProto()
	var mu sync.Mutex
	var errs []string
	var wg sync.WaitGroup
	for _, s := range shards {
		for _, r := range rt.replicas[s] {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cctx, cancel := context.WithTimeout(ctx, rt.timeout)
				defer cancel()
				resp, err := r.client.SetPlacementMap(cctx, pm)
				if err == nil && !resp.Accepted {
					err = fmt.Errorf("rejected: replica holds v%d", resp.VersionInForce)
				}
				if err != nil {
					mu.Lock()
					errs = append(errs, r.name+": "+err.Error())
					mu.Unlock()
				}
			}()
		}
	}
	wg.Wait()
	if len(errs) > 0 {
		slices.Sort(errs)
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// ClusterStatus asks every replica for its applied offsets, each within the fan-out timeout.
func (rt *router) ClusterStatus(ctx context.Context, _ *pb.ClusterStatusRequest) (*pb.ClusterStatusResponse, error) {
	resp := &pb.ClusterStatusResponse{PlacementMapVersion: rt.pmap.Load().Version}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for shard, reps := range rt.replicas {
		for j, r := range reps {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cctx, cancel := context.WithTimeout(ctx, rt.timeout)
				defer cancel()
				row := &pb.ReplicaStatus{ShardId: shard, ReplicaId: uint32(j)}
				if ao, err := r.client.AppliedOffset(cctx, &pb.AppliedOffsetRequest{}); err == nil {
					row.Reachable = true
					row.MinAppliedOffset = ao.MinAppliedOffset
					row.PlacementMapVersion = ao.PlacementMapVersion
					row.LiveCount = ao.LiveCount
					row.TailBufferDepth = ao.TailBufferDepth
				}
				mu.Lock()
				resp.Replicas = append(resp.Replicas, row)
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
	slices.SortFunc(resp.Replicas, func(a, b *pb.ReplicaStatus) int {
		if c := strings.Compare(a.ShardId, b.ShardId); c != 0 {
			return c
		}
		return int(a.ReplicaId) - int(b.ReplicaId)
	})
	return resp, nil
}
