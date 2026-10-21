package main

import (
	"context"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/praveenkullu/vectorstore/internal/merge"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// replica is one shard-{i}-r{j}. What the router knows about it is learned from its answers:
// applied offset from every ShardSearchResponse, latency from timing them, and whether the last
// attempt failed. No extra RPCs are spent on selection (ADR-004).
type replica struct {
	name      string
	client    pb.ShardClient
	applied   atomic.Uint64
	latencyNs atomic.Int64 // exponentially weighted moving average; 0 = never measured
	failed    atomic.Bool
}

func (r *replica) observe(d time.Duration, applied uint64) {
	r.applied.Store(applied)
	r.failed.Store(false)
	old := r.latencyNs.Load()
	if old == 0 {
		r.latencyNs.Store(int64(d))
		return
	}
	r.latencyNs.Store(old + (int64(d)-old)/8)
}

// order returns the replicas in the order to try them, per VS_REPLICA_SELECT. A replica whose
// last attempt failed always goes last, so failover costs at most one timeout per failure.
func (rt *router) order(shard string, minOffset uint64) []*replica {
	out := slices.Clone(rt.replicas[shard])
	if rt.replicaSelect == "round_robin" {
		n := int(rt.rr[shard].Add(1)) % len(out)
		out = append(out[n:], out[:n]...)
		slices.SortStableFunc(out, func(a, b *replica) int { return boolCmp(a.failed.Load(), b.failed.Load()) })
		return out
	}
	slices.SortStableFunc(out, func(a, b *replica) int {
		if c := boolCmp(a.failed.Load(), b.failed.Load()); c != 0 {
			return c
		}
		if rt.replicaSelect == "offset_then_latency" && minOffset > 0 {
			if c := boolCmp(a.applied.Load() < minOffset, b.applied.Load() < minOffset); c != 0 {
				return c
			}
		}
		return int(sign(a.latencyNs.Load() - b.latencyNs.Load()))
	})
	return out
}

// shardResult is one shard's contribution to a query.
type shardResult struct {
	neighbors []merge.Neighbor
	ok        bool
	stale     bool // every replica that answered refused for min_offset
}

// queryShard asks the shard's replicas in order until one answers. Each attempt gets its own
// VS_ROUTER_FANOUT_TIMEOUT_MS deadline: failover first, degrade only when every replica fails.
func (rt *router) queryShard(ctx context.Context, shard string, parts []uint32, req *pb.SearchRequest) shardResult {
	sreq := &pb.ShardSearchRequest{Namespace: req.Namespace, Query: req.Query, K: req.K,
		Partitions: parts, MinOffset: req.MinOffset, EfSearch: req.EfSearch}
	res := shardResult{stale: true}
	for _, r := range rt.order(shard, req.MinOffset) {
		actx, cancel := context.WithTimeout(ctx, rt.timeout)
		t0 := time.Now()
		resp, err := r.client.Search(actx, sreq)
		cancel()
		if err == nil {
			r.observe(time.Since(t0), resp.AppliedOffset)
			for _, n := range resp.Neighbors {
				res.neighbors = append(res.neighbors, merge.Neighbor{ID: n.Id, Distance: n.Distance, Partition: n.Partition})
			}
			res.ok, res.stale = true, false
			return res
		}
		if ctx.Err() != nil {
			break
		}
		if applied, ok := staleApplied(err); ok {
			r.applied.Store(applied) // alive but behind: not a failure
			continue
		}
		res.stale = false
		r.failed.Store(true)
		if status.Code(err) == codes.InvalidArgument {
			rt.log.Error("shard rejected partitions: placement maps disagree", "replica", r.name, "err", err)
		} else {
			rt.log.Debug("replica failed", "replica", r.name, "err", err)
		}
	}
	return res
}

// staleApplied recognises the STALE_REPLICA error (ADR-004) and returns the replica's offset.
func staleApplied(err error) (uint64, bool) {
	st := status.Convert(err)
	if st.Code() != codes.Unavailable {
		return 0, false
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Reason == "STALE_REPLICA" {
			off, _ := strconv.ParseUint(info.Metadata["applied_offset"], 10, 64)
			return off, true
		}
	}
	return 0, false
}

func boolCmp(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	}
	return -1
}

func sign(x int64) int64 {
	switch {
	case x < 0:
		return -1
	case x > 0:
		return 1
	}
	return 0
}
