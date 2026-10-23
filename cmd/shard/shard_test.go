package main

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/praveenkullu/vectorstore/internal/consumer"
	cfake "github.com/praveenkullu/vectorstore/internal/consumer/fake"
	"github.com/praveenkullu/vectorstore/internal/index"
	ifake "github.com/praveenkullu/vectorstore/internal/index/fake"
	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

const dim = 4

// harness runs shard-0 of 2 over 4 partitions (it owns 0 and 2) with the fake index and log.
type harness struct {
	log    *cfake.Log
	client pb.ShardClient
	srv    *server
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	log := cfake.NewLog()
	idx, _ := ifake.New(dim, ifake.L2, 10_000)
	pmap := placement.Initial("hash", 4, 2, nil)
	cons, err := consumer.New(log.Source(3), idx, consumer.Options{Partitions: pmap.PartitionsFor("shard-0"), BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cons.Recover(context.Background(), consumer.FullReplay); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { cons.Run(ctx); close(done) }()

	srv := &server{shardID: "shard-0", replica: "shard-0-r0", dim: dim, efSearch: 64, idx: idx, cons: cons,
		metrics: newShardMetrics(prometheus.NewRegistry(), cons, idx), log: slog.Default()}
	srv.pmap.Store(pmap)
	srv.recovered.Store(true)
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	pb.RegisterShardServer(gs, srv)
	go gs.Serve(lis)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(); gs.Stop(); cancel(); <-done })
	return &harness{log: log, client: pb.NewShardClient(conn), srv: srv}
}

func (h *harness) insert(t *testing.T, p uint32, id uint64, v []float32) int64 {
	b, _ := proto.Marshal(&pb.LogRecord{Op: pb.LogRecord_INSERT, Namespace: "ns", Id: id, Values: v})
	return h.log.Append(p, b)
}

func (h *harness) delete(t *testing.T, p uint32, id uint64) int64 {
	b, _ := proto.Marshal(&pb.LogRecord{Op: pb.LogRecord_DELETE, Namespace: "ns", Id: id})
	return h.log.Append(p, b)
}

// waitApplied waits until partition p's applied (next) offset passes off.
func (h *harness) waitApplied(t *testing.T, p uint32, off int64) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if h.srv.cons.AppliedOffsets()[p] > off {
			return
		}
	}
	t.Fatalf("partition %d never applied offset %d", p, off)
}

func (h *harness) search(t *testing.T, req *pb.ShardSearchRequest) (*pb.ShardSearchResponse, error) {
	if req.Namespace == "" {
		req.Namespace = "ns"
	}
	if req.K == 0 {
		req.K = 10
	}
	return h.client.Search(context.Background(), req)
}

func TestRoundTripAndMergeAcrossPartitions(t *testing.T) {
	h := newHarness(t)
	h.insert(t, 0, 1, []float32{0, 0, 0, 0})
	h.insert(t, 2, 2, []float32{1, 0, 0, 0})
	h.insert(t, 0, 3, []float32{2, 0, 0, 0})
	h.waitApplied(t, 0, 1)
	h.waitApplied(t, 2, 0)
	resp, err := h.search(t, &pb.ShardSearchRequest{Query: []float32{0.9, 0, 0, 0}, K: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Neighbors) != 2 || resp.Neighbors[0].Id != 2 || resp.Neighbors[0].Partition != 2 ||
		resp.Neighbors[1].Id != 1 || resp.Neighbors[1].Partition != 0 {
		t.Fatalf("want ids 2 (partition 2) then 1 (partition 0), got %v", resp.Neighbors)
	}
	if len(resp.PartitionsSearched) != 2 {
		t.Fatalf("empty partitions list means all owned: searched %v", resp.PartitionsSearched)
	}
}

func TestPartitionFilter(t *testing.T) {
	h := newHarness(t)
	h.insert(t, 0, 1, []float32{0, 0, 0, 0})
	off := h.insert(t, 2, 2, []float32{0, 0, 0, 0})
	h.waitApplied(t, 2, off)
	h.waitApplied(t, 0, 0)
	resp, err := h.search(t, &pb.ShardSearchRequest{Query: []float32{0, 0, 0, 0}, Partitions: []uint32{2}})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Neighbors) != 1 || resp.Neighbors[0].Id != 2 {
		t.Fatalf("only partition 2 was asked for: %v", resp.Neighbors)
	}
	_, err = h.search(t, &pb.ShardSearchRequest{Query: []float32{0, 0, 0, 0}, Partitions: []uint32{1}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("partition 1 belongs to shard-1: want INVALID_ARGUMENT, got %v", err)
	}
}

func TestMinOffset(t *testing.T) {
	h := newHarness(t)
	h.insert(t, 0, 1, []float32{0, 0, 0, 0})
	off := h.insert(t, 2, 2, []float32{0, 0, 0, 0})
	h.waitApplied(t, 2, off)
	h.waitApplied(t, 0, 0)
	// Both partitions have applied 1 record, so the minimum applied (next) offset is 1.
	if _, err := h.search(t, &pb.ShardSearchRequest{Query: []float32{0, 0, 0, 0}, MinOffset: 1}); err != nil {
		t.Fatalf("min_offset 1 is met: %v", err)
	}
	_, err := h.search(t, &pb.ShardSearchRequest{Query: []float32{0, 0, 0, 0}, MinOffset: 2})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("min_offset 2 is not met: want UNAVAILABLE, got %v", err)
	}
	var reason string
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			reason = info.Reason + "/" + info.Metadata["applied_offset"]
		}
	}
	if reason != "STALE_REPLICA/1" {
		t.Fatalf("stale error must carry ErrorInfo STALE_REPLICA with applied_offset 1, got %q", reason)
	}
}

func TestEmptyResultStillReportsOffsetAndPartitions(t *testing.T) {
	h := newHarness(t)
	resp, err := h.search(t, &pb.ShardSearchRequest{Namespace: "nobody", Query: []float32{0, 0, 0, 0}})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Neighbors) != 0 || len(resp.PartitionsSearched) != 2 {
		t.Fatalf("got %v", resp)
	}
}

func TestDeleteReflected(t *testing.T) {
	h := newHarness(t)
	h.insert(t, 0, 1, []float32{0, 0, 0, 0})
	off := h.delete(t, 0, 1)
	h.waitApplied(t, 0, off)
	resp, err := h.search(t, &pb.ShardSearchRequest{Query: []float32{0, 0, 0, 0}})
	if err != nil || len(resp.Neighbors) != 0 {
		t.Fatalf("deleted vector returned: %v %v", resp, err)
	}
}

func TestSetPlacementMap(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v1 := placement.Initial("hash", 4, 2, nil)
	resp, err := h.client.SetPlacementMap(ctx, v1.ToProto())
	if err != nil || !resp.Accepted || resp.VersionInForce != 1 {
		t.Fatalf("equal version is idempotent: %v %v", resp, err)
	}
	v2 := v1.WithMove(1, "shard-0")
	off := h.insert(t, 1, 9, []float32{5, 5, 5, 5})
	if resp, err = h.client.SetPlacementMap(ctx, v2.ToProto()); err != nil || !resp.Accepted || resp.VersionInForce != 2 {
		t.Fatalf("higher version must be accepted: %v %v", resp, err)
	}
	h.waitApplied(t, 1, off) // the new partition is replayed from 0
	got, err := h.search(t, &pb.ShardSearchRequest{Query: []float32{5, 5, 5, 5}, Partitions: []uint32{1}})
	if err != nil || len(got.Neighbors) != 1 || got.Neighbors[0].Id != 9 {
		t.Fatalf("moved-in partition not searchable: %v %v", got, err)
	}
	if resp, err = h.client.SetPlacementMap(ctx, v1.ToProto()); err != nil || resp.Accepted || resp.VersionInForce != 2 {
		t.Fatalf("lower version must be rejected: %v %v", resp, err)
	}
	ao, _ := h.client.AppliedOffset(ctx, &pb.AppliedOffsetRequest{})
	if ao.PlacementMapVersion != 2 || len(ao.OffsetByPartition) != 3 {
		t.Fatalf("AppliedOffset after move: %v", ao)
	}
}

func TestAppliedOffsetUnderConcurrentInserts(t *testing.T) {
	h := newHarness(t)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				h.insert(t, uint32(2*(w%2)), uint64(w*1000+i), []float32{float32(i), 0, 0, 0})
			}
		}(w)
	}
	stop := make(chan struct{})
	go func() { // concurrent readers, for the race detector
		for {
			select {
			case <-stop:
				return
			default:
				h.client.AppliedOffset(context.Background(), &pb.AppliedOffsetRequest{})
				h.search(t, &pb.ShardSearchRequest{Query: []float32{1, 0, 0, 0}})
			}
		}
	}()
	wg.Wait()
	h.waitApplied(t, 0, 199)
	h.waitApplied(t, 2, 199)
	close(stop)
	ao, err := h.client.AppliedOffset(context.Background(), &pb.AppliedOffsetRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if ao.OffsetByPartition[0] != 200 || ao.OffsetByPartition[2] != 200 || ao.MinAppliedOffset != 200 || ao.LiveCount != 400 {
		t.Fatalf("AppliedOffset = %v", ao)
	}
}

func TestHealthAndValidation(t *testing.T) {
	h := newHarness(t)
	hr, err := h.client.Health(context.Background(), &pb.HealthRequest{})
	if err != nil || hr.Status != pb.HealthResponse_SERVING || hr.ServiceId != "shard-0-r0" {
		t.Fatalf("health: %v %v", hr, err)
	}
	if _, err := h.search(t, &pb.ShardSearchRequest{Query: []float32{0, 0}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("wrong dim: want INVALID_ARGUMENT, got %v", err)
	}
}

func TestListenAddress(t *testing.T) {
	if a, err := listenAddress("shard-%d-r%d:50051", 3, 1); err != nil || a != ":50051" {
		t.Fatalf("%q %v", a, err)
	}
}

// multi wraps the fake index as an index.MultiSearcher and counts the calls.
type multi struct {
	index.Index
	calls atomic.Int64
}

func (m *multi) SearchMany(ctx context.Context, names []string, q []float32, k, ef int) ([][]index.Neighbor, error) {
	m.calls.Add(1)
	out := make([][]index.Neighbor, len(names))
	for i, n := range names {
		var err error
		if out[i], err = m.Index.Search(ctx, n, q, k, ef); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func TestSearchUsesMultiSearcher(t *testing.T) {
	h := newHarness(t)
	h.insert(t, 0, 1, []float32{0, 0, 0, 0})
	h.insert(t, 2, 2, []float32{1, 0, 0, 0})
	h.waitApplied(t, 0, 0)
	h.waitApplied(t, 2, 0)
	req := &pb.ShardSearchRequest{Query: []float32{0.9, 0, 0, 0}, K: 2}
	want, err := h.search(t, req)
	if err != nil {
		t.Fatal(err)
	}
	m := &multi{Index: h.srv.idx}
	h.srv.idx = m
	got, err := h.search(t, req)
	if err != nil {
		t.Fatal(err)
	}
	if m.calls.Load() != 1 {
		t.Fatalf("one SearchMany call per shard search, got %d", m.calls.Load())
	}
	if !proto.Equal(got, want) {
		t.Fatalf("SearchMany path %v, per-partition path %v", got, want)
	}
}
