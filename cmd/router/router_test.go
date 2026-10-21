package main

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/praveenkullu/vectorstore/cmd/router/internal/fakeshard"
	"github.com/praveenkullu/vectorstore/internal/config"
	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// cluster is 4 shards x 2 replicas over 8 partitions (shard i owns i and i+4), dim 2.
type cluster struct {
	rt    *router
	fakes map[string]*fakeshard.Shard // "shard-1-r0" -> fake
}

func newCluster(t *testing.T, env ...string) *cluster {
	t.Helper()
	base := []string{"VS_SHARD_COUNT=4", "VS_REPLICATION_FACTOR=2", "VS_PARTITIONS=8", "VS_INDEX_DIM=2",
		"VS_ROUTER_FANOUT_TIMEOUT_MS=100", "VS_ROUTER_PROBE=2"}
	cfg, err := config.LoadFrom(append(base, env...))
	if err != nil {
		t.Fatal(err)
	}
	var cents [][]float32
	if cfg.PlacementMode == "centroid" {
		for p := 0; p < 8; p++ {
			cents = append(cents, []float32{float32(p * 10), 0})
		}
	}
	rm, err := newRoutedMap(placement.Initial(cfg.PlacementMode, 8, 4, cents), "l2")
	if err != nil {
		t.Fatal(err)
	}
	c := &cluster{fakes: map[string]*fakeshard.Shard{}}
	c.rt, err = newRouter(cfg, rm, slog.Default(), func(addr string) (pb.ShardClient, error) {
		var i, j int
		fmt.Sscanf(addr, "shard-%d-r%d:50051", &i, &j)
		name := fmt.Sprintf("shard-%d-r%d", i, j)
		f := fakeshard.Start(name)
		t.Cleanup(f.Stop)
		// Each shard holds one neighbour per owned partition; the id encodes shard and partition.
		f.SetNeighbors(
			&pb.Neighbor{Id: uint64(100 + i), Distance: float32(i), Partition: uint32(i)},
			&pb.Neighbor{Id: uint64(200 + i), Distance: float32(i) + 0.5, Partition: uint32(i + 4)},
		)
		f.SetApplied(10)
		c.fakes[name] = f
		return f.Client(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *cluster) search(req *pb.SearchRequest) (*pb.SearchResponse, error) {
	if req.K == 0 {
		req.K = 8
	}
	if req.Query == nil {
		req.Query = []float32{0, 0}
	}
	return c.rt.Search(context.Background(), req)
}

func ids(resp *pb.SearchResponse) []uint64 {
	var out []uint64
	for _, n := range resp.Neighbors {
		out = append(out, n.Id)
	}
	return out
}

func TestAllUp(t *testing.T) {
	c := newCluster(t)
	resp, err := c.search(&pb.SearchRequest{K: 3})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Coverage != 1 || resp.Degraded || len(resp.MissingPartitions) != 0 || resp.ShardsTouched != 4 {
		t.Fatalf("all up: %v", resp)
	}
	if got := ids(resp); !slices.Equal(got, []uint64{100, 200, 101}) {
		t.Fatalf("merged top-3 = %v", got)
	}
	if resp.PlacementMapVersion != 1 {
		t.Fatalf("placement_map_version = %d", resp.PlacementMapVersion)
	}
}

func TestOneReplicaDownKeepsCoverage(t *testing.T) {
	c := newCluster(t)
	c.fakes["shard-1-r0"].SetDown(true)
	c.fakes["shard-1-r1"].SetDown(false)
	for i := 0; i < 5; i++ {
		resp, err := c.search(&pb.SearchRequest{})
		if err != nil || resp.Coverage != 1 || resp.Degraded {
			t.Fatalf("one replica down must not reduce coverage: %v %v", resp, err)
		}
	}
	// After the first failure the dead replica is tried last, so it stops costing anything.
	before := c.fakes["shard-1-r0"].Calls.Load()
	c.search(&pb.SearchRequest{})
	if c.fakes["shard-1-r0"].Calls.Load() != before {
		t.Fatal("a replica that just failed should be tried after the healthy one")
	}
}

func TestBothReplicasDownDegrades(t *testing.T) {
	c := newCluster(t)
	c.fakes["shard-1-r0"].SetDown(true)
	c.fakes["shard-1-r1"].SetDown(true)
	resp, err := c.search(&pb.SearchRequest{})
	if err != nil {
		t.Fatalf("default is to degrade, not fail: %v", err)
	}
	if resp.Coverage != 0.75 || !resp.Degraded || !slices.Equal(resp.MissingPartitions, []uint32{1, 5}) {
		t.Fatalf("got coverage %v missing %v degraded %v", resp.Coverage, resp.MissingPartitions, resp.Degraded)
	}
	if slices.Contains(ids(resp), 101) || resp.ShardsTouched != 4 {
		t.Fatalf("results from the dead shard: %v", resp)
	}
}

func TestMinCoverage(t *testing.T) {
	c := newCluster(t)
	c.fakes["shard-2-r0"].SetDown(true)
	c.fakes["shard-2-r1"].SetDown(true)
	_, err := c.search(&pb.SearchRequest{MinCoverage: 1})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("want FAILED_PRECONDITION, got %v", err)
	}
	var detail *pb.CoverageDetail
	for _, d := range status.Convert(err).Details() {
		if cd, ok := d.(*pb.CoverageDetail); ok {
			detail = cd
		}
	}
	if detail == nil || detail.Coverage != 0.75 || !slices.Equal(detail.MissingPartitions, []uint32{2, 6}) {
		t.Fatalf("CoverageDetail = %v", detail)
	}
	if _, err := c.search(&pb.SearchRequest{MinCoverage: 0.75}); err != nil {
		t.Fatalf("0.75 is met: %v", err)
	}
}

func TestServerSideMinCoverage(t *testing.T) {
	c := newCluster(t, "VS_ROUTER_MIN_COVERAGE=0.9")
	c.fakes["shard-0-r0"].SetDown(true)
	c.fakes["shard-0-r1"].SetDown(true)
	if _, err := c.search(&pb.SearchRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("VS_ROUTER_MIN_COVERAGE is a floor: want FAILED_PRECONDITION, got %v", err)
	}
}

func TestSlowShardCountsAsMissing(t *testing.T) {
	c := newCluster(t)
	c.fakes["shard-3-r0"].SetDelay(time.Second)
	c.fakes["shard-3-r1"].SetDelay(time.Second)
	t0 := time.Now()
	resp, err := c.search(&pb.SearchRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(t0); took > 500*time.Millisecond {
		t.Fatalf("a slow shard held the query for %v (timeout 100ms per replica)", took)
	}
	if resp.Coverage != 0.75 || !slices.Equal(resp.MissingPartitions, []uint32{3, 7}) {
		t.Fatalf("slow shard: %v", resp)
	}
}

func TestMinOffset(t *testing.T) {
	c := newCluster(t)
	c.fakes["shard-0-r0"].SetApplied(5)
	c.fakes["shard-0-r1"].SetApplied(20)
	resp, err := c.search(&pb.SearchRequest{MinOffset: 10})
	if err != nil || resp.Coverage != 1 {
		t.Fatalf("the fresh replica must serve: %v %v", resp, err)
	}
	c.fakes["shard-0-r1"].SetApplied(5)
	_, err = c.search(&pb.SearchRequest{MinOffset: 10})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("no replica fresh enough: want UNAVAILABLE, got %v", err)
	}
}

func TestCentroidModeTouchesFewerShards(t *testing.T) {
	c := newCluster(t, "VS_PLACEMENT_MODE=centroid", "VS_CENTROIDS_PATH=/unused")
	// Query at x=41 is nearest centroids 4 (x=40) and 5 (x=50): shards 0 and 1.
	resp, err := c.search(&pb.SearchRequest{Query: []float32{41, 0}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.ShardsTouched != 2 {
		t.Fatalf("probe 2 should touch 2 shards, touched %d", resp.ShardsTouched)
	}
	if got := ids(resp); !slices.Equal(got, []uint64{200, 201}) {
		t.Fatalf("want only partitions 4 and 5 (ids 200, 201), got %v", got)
	}
	if c.fakes["shard-2-r0"].Calls.Load()+c.fakes["shard-2-r1"].Calls.Load() != 0 {
		t.Fatal("shard-2 owns no probed partition but was asked")
	}
}

func TestMovePartition(t *testing.T) {
	c := newCluster(t)
	resp, err := c.rt.MovePartition(context.Background(), &pb.MovePartitionRequest{Partition: 5, ToShard: "shard-3"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.NewVersion != 2 || resp.FromShard != "shard-1" {
		t.Fatalf("move: %v", resp)
	}
	for name, f := range c.fakes {
		if maps := f.Maps(); len(maps) != 1 || maps[0].Version != 2 {
			t.Fatalf("%s did not receive v2: %v", name, maps)
		}
	}
	m, _ := c.rt.GetPlacementMap(context.Background(), &pb.GetPlacementMapRequest{})
	if m.Version != 2 || m.PartitionToShard[5] != "shard-3" {
		t.Fatalf("map after move: %v", m)
	}
	if _, err := c.rt.MovePartition(context.Background(), &pb.MovePartitionRequest{Partition: 5, ToShard: "shard-9"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown shard: %v", err)
	}
}

func TestClusterStatus(t *testing.T) {
	c := newCluster(t)
	c.fakes["shard-2-r1"].SetDown(true)
	st, err := c.rt.ClusterStatus(context.Background(), &pb.ClusterStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Replicas) != 8 || st.Replicas[5].ShardId != "shard-2" || st.Replicas[5].ReplicaId != 1 || st.Replicas[5].Reachable {
		t.Fatalf("status: %v", st.Replicas)
	}
	if !st.Replicas[0].Reachable || st.Replicas[0].MinAppliedOffset != 10 {
		t.Fatalf("status row 0: %v", st.Replicas[0])
	}
}

func TestValidation(t *testing.T) {
	c := newCluster(t)
	if _, err := c.search(&pb.SearchRequest{Query: []float32{1, 2, 3}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("wrong dim: %v", err)
	}
	if _, err := c.search(&pb.SearchRequest{MinCoverage: 2}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad min_coverage: %v", err)
	}
}

func TestRoundRobinAlternates(t *testing.T) {
	c := newCluster(t, "VS_REPLICA_SELECT=round_robin")
	for i := 0; i < 10; i++ {
		c.search(&pb.SearchRequest{})
	}
	a, b := c.fakes["shard-0-r0"].Calls.Load(), c.fakes["shard-0-r1"].Calls.Load()
	if a != 5 || b != 5 {
		t.Fatalf("round robin split %d/%d", a, b)
	}
}
