package main

import (
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// coverage is what the query did not see. coverage = shards that answered / shards asked;
// missing lists every partition owned by a shard none of whose replicas answered.
type coverage struct {
	coverage   float64
	missing    []uint32
	stale      bool // a shard's replicas were all alive but behind min_offset
	staleShard string
}

func computeCoverage(shards []string, byShard map[string][]uint32, results []shardResult) coverage {
	c := coverage{coverage: 1, missing: []uint32{}}
	if len(shards) == 0 {
		return c
	}
	ok := 0
	for i, r := range results {
		switch {
		case r.ok:
			ok++
		case r.stale:
			c.stale, c.staleShard = true, shards[i]
		default:
			c.missing = append(c.missing, byShard[shards[i]]...)
		}
	}
	slices.Sort(c.missing)
	c.coverage = float64(ok) / float64(len(shards))
	return c
}

// enforce fails the query when coverage is below max(request, VS_ROUTER_MIN_COVERAGE), with
// the achieved coverage in a CoverageDetail. Otherwise degraded results are returned with
// their metadata: degrading is the default, failing is opt-in.
func (rt *router) enforce(c coverage, requested float32) error {
	floor := max(float64(requested), rt.minCoverage)
	if c.coverage >= floor {
		return nil
	}
	st := status.Newf(codes.FailedPrecondition, "coverage %.3f below min_coverage %.3f", c.coverage, floor)
	if withDetail, err := st.WithDetails(&pb.CoverageDetail{
		Coverage: float32(c.coverage), MinCoverage: float32(floor), MissingPartitions: c.missing,
	}); err == nil {
		st = withDetail
	}
	return st.Err()
}
