package main

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/praveenkullu/vectorstore/internal/index"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// Search runs one search per requested partition (each is its own graph, ADR-003) in parallel
// and merges them into the k nearest.
//
//   - min_offset is a precondition: if the minimum applied offset is below it the answer would
//     be stale, so the shard returns UNAVAILABLE and the router tries another replica.
//   - A requested partition this shard does not own is INVALID_ARGUMENT: the router's map is
//     stale and that must be loud. No partitions listed means all owned partitions.
//   - applied_offset and partitions_searched are set on every response, including empty ones.
func (s *server) Search(ctx context.Context, req *pb.ShardSearchRequest) (*pb.ShardSearchResponse, error) {
	t0 := time.Now()
	defer func() { s.metrics.searchDuration.Observe(time.Since(t0).Seconds()) }()

	if req.K == 0 {
		return nil, status.Error(codes.InvalidArgument, "k must be positive")
	}
	if len(req.Query) != s.dim {
		return nil, status.Errorf(codes.InvalidArgument, "query has dim %d, want %d", len(req.Query), s.dim)
	}
	owned := s.owned()
	parts := req.Partitions
	if len(parts) == 0 {
		parts = owned
	}
	for _, p := range parts {
		if !contains(owned, p) {
			return nil, status.Errorf(codes.InvalidArgument,
				"partition %d is not owned by %s under placement map v%d", p, s.replica, s.pmap.Load().Version)
		}
	}
	applied := uint64(s.cons.MinApplied())
	if req.MinOffset > 0 && applied < req.MinOffset {
		return nil, staleError(s.replica, applied, req.MinOffset)
	}
	ef := int(req.EfSearch)
	if ef == 0 {
		ef = s.efSearch
	}

	results := make([][]*pb.Neighbor, len(parts))
	g, gctx := errgroup.WithContext(ctx)
	for i, p := range parts {
		g.Go(func() error {
			got, err := s.idx.Search(gctx, index.PartitionNamespace(req.Namespace, p), req.Query, int(req.K), ef)
			if err != nil {
				return err
			}
			out := make([]*pb.Neighbor, len(got))
			for j, n := range got {
				out[j] = &pb.Neighbor{Id: n.ID, Distance: n.Distance, Partition: p}
			}
			results[i] = out
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Errorf(codes.Internal, "index search: %v", err)
	}
	return &pb.ShardSearchResponse{
		Neighbors:          mergeTopK(results, int(req.K)),
		AppliedOffset:      applied,
		PartitionsSearched: parts,
	}, nil
}

// mergeTopK merges per-partition result lists (each nearest first) into the k nearest overall,
// ties broken by id so the order is deterministic. An id lives in exactly one partition, so no
// de-duplication is needed.
func mergeTopK(lists [][]*pb.Neighbor, k int) []*pb.Neighbor {
	var all []*pb.Neighbor
	for _, l := range lists {
		all = append(all, l...)
	}
	slices.SortFunc(all, func(a, b *pb.Neighbor) int {
		return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.Id, b.Id))
	})
	if len(all) > k {
		all = all[:k]
	}
	return all
}

// staleError is UNAVAILABLE with an ErrorInfo the router recognises (ADR-004), so a stale
// replica is not mistaken for a dead one.
func staleError(replica string, applied, want uint64) error {
	st := status.Newf(codes.Unavailable, "%s has applied offset %d, request needs %d", replica, applied, want)
	st, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: "STALE_REPLICA", Domain: "vectorstore.v1",
		Metadata: map[string]string{"applied_offset": strconv.FormatUint(applied, 10)},
	})
	if err != nil {
		return status.Errorf(codes.Unavailable, "%s has applied offset %d, request needs %d", replica, applied, want)
	}
	return st.Err()
}
