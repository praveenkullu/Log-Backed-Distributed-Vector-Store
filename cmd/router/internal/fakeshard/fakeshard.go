// Package fakeshard is an in-process Shard server for router tests: fixed neighbours, chosen
// applied offset, artificial latency, and a "down" switch. No index, no log, no Docker.
package fakeshard

import (
	"context"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

type Shard struct {
	pb.UnimplementedShardServer
	Name string

	mu        sync.Mutex
	neighbors []*pb.Neighbor
	applied   uint64
	delay     time.Duration
	down      bool
	maps      []*pb.PlacementMap

	Calls atomic.Int64 // Search calls received

	lis  *bufconn.Listener
	srv  *grpc.Server
	conn *grpc.ClientConn
}

// Start serves a fake shard over an in-memory connection; Client talks to it.
func Start(name string) *Shard {
	s := &Shard{Name: name, lis: bufconn.Listen(1 << 20), srv: grpc.NewServer()}
	pb.RegisterShardServer(s.srv, s)
	go s.srv.Serve(s.lis)
	s.conn, _ = grpc.NewClient("passthrough:///"+name,
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return s.lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	return s
}

func (s *Shard) Client() pb.ShardClient { return pb.NewShardClient(s.conn) }

func (s *Shard) Stop() { s.conn.Close(); s.srv.Stop() }

// SetNeighbors fixes what Search returns (filtered to the requested partitions, truncated to k).
func (s *Shard) SetNeighbors(ns ...*pb.Neighbor) { s.mu.Lock(); s.neighbors = ns; s.mu.Unlock() }
func (s *Shard) SetApplied(off uint64)           { s.mu.Lock(); s.applied = off; s.mu.Unlock() }
func (s *Shard) SetDelay(d time.Duration)        { s.mu.Lock(); s.delay = d; s.mu.Unlock() }
func (s *Shard) SetDown(down bool)               { s.mu.Lock(); s.down = down; s.mu.Unlock() }

// Maps returns the placement maps pushed to this shard.
func (s *Shard) Maps() []*pb.PlacementMap {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.maps)
}

func (s *Shard) state() ([]*pb.Neighbor, uint64, time.Duration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.neighbors, s.applied, s.delay, s.down
}

func (s *Shard) Search(ctx context.Context, req *pb.ShardSearchRequest) (*pb.ShardSearchResponse, error) {
	s.Calls.Add(1)
	ns, applied, delay, down := s.state()
	if down {
		return nil, status.Error(codes.Unavailable, s.Name+" is down")
	}
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if req.MinOffset > 0 && applied < req.MinOffset {
		st, _ := status.New(codes.Unavailable, s.Name+" is stale").WithDetails(&errdetails.ErrorInfo{
			Reason: "STALE_REPLICA", Domain: "vectorstore.v1",
			Metadata: map[string]string{"applied_offset": strconv.FormatUint(applied, 10)}})
		return nil, st.Err()
	}
	var out []*pb.Neighbor
	for _, n := range ns {
		if slices.Contains(req.Partitions, n.Partition) {
			out = append(out, n)
		}
	}
	slices.SortFunc(out, func(a, b *pb.Neighbor) int {
		if a.Distance < b.Distance {
			return -1
		} else if a.Distance > b.Distance {
			return 1
		}
		return 0
	})
	if len(out) > int(req.K) {
		out = out[:req.K]
	}
	return &pb.ShardSearchResponse{Neighbors: out, AppliedOffset: applied, PartitionsSearched: req.Partitions}, nil
}

func (s *Shard) AppliedOffset(context.Context, *pb.AppliedOffsetRequest) (*pb.AppliedOffsetResponse, error) {
	_, applied, _, down := s.state()
	if down {
		return nil, status.Error(codes.Unavailable, s.Name+" is down")
	}
	return &pb.AppliedOffsetResponse{MinAppliedOffset: applied}, nil
}

func (s *Shard) SetPlacementMap(_ context.Context, m *pb.PlacementMap) (*pb.SetPlacementMapResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return nil, status.Error(codes.Unavailable, s.Name+" is down")
	}
	s.maps = append(s.maps, m)
	return &pb.SetPlacementMapResponse{VersionInForce: m.Version, Accepted: true}, nil
}

func (s *Shard) Health(context.Context, *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: pb.HealthResponse_SERVING, ServiceId: s.Name}, nil
}
