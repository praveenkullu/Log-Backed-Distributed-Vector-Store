package main

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/praveenkullu/vectorstore/internal/consumer"
	"github.com/praveenkullu/vectorstore/internal/index"
	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// server implements the Shard service. It wires the index (M1), placement map (M2) and
// consumer (M3) together and owns no algorithm.
type server struct {
	pb.UnimplementedShardServer

	shardID   string // "shard-0"
	replica   string // "shard-0-r1"
	dim       int
	efSearch  int
	idx       index.Index
	cons      *consumer.Consumer
	metrics   *shardMetrics
	log       *slog.Logger
	recovered atomic.Bool

	mapMu sync.Mutex // serialises SetPlacementMap
	pmap  atomic.Pointer[placement.PlacementMap]
}

func (s *server) Health(context.Context, *pb.HealthRequest) (*pb.HealthResponse, error) {
	st := pb.HealthResponse_SERVING
	detail := fmt.Sprintf("queue_depth=%d", s.cons.QueueDepth())
	if !s.recovered.Load() {
		st, detail = pb.HealthResponse_NOT_SERVING, "recovering"
	}
	return &pb.HealthResponse{Status: st, ServiceId: s.replica, Detail: detail}, nil
}

func (s *server) AppliedOffset(ctx context.Context, _ *pb.AppliedOffsetRequest) (*pb.AppliedOffsetResponse, error) {
	stats, err := s.idx.Stats(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "index stats: %v", err)
	}
	resp := &pb.AppliedOffsetResponse{
		OffsetByPartition:   map[uint32]uint64{},
		MinAppliedOffset:    uint64(s.cons.MinApplied()),
		PlacementMapVersion: s.pmap.Load().Version,
		LiveCount:           stats.Live,
		// No tail buffer is built (week-2 gate); this reports what one would hold: records the
		// broker has that are not applied yet.
		TailBufferDepth: uint32(s.cons.QueueDepth()),
	}
	for p, n := range s.cons.AppliedOffsets() {
		resp.OffsetByPartition[p] = uint64(n)
	}
	return resp, nil
}

func (s *server) Checkpoint(ctx context.Context, _ *pb.CheckpointRequest) (*pb.CheckpointResponse, error) {
	t0 := time.Now()
	dir, offs, err := s.cons.Checkpoint(ctx)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "checkpoint: %v", err)
	}
	resp := &pb.CheckpointResponse{Dir: dir, OffsetByPartition: map[uint32]uint64{}, DurationUs: time.Since(t0).Microseconds()}
	for p, n := range offs {
		resp.OffsetByPartition[p] = uint64(n)
	}
	return resp, nil
}

// SetPlacementMap accepts only a strictly greater version, is idempotent at an equal one, and
// rejects (with a log line) a lower one, so a split-brain map shows up in the logs.
func (s *server) SetPlacementMap(_ context.Context, req *pb.PlacementMap) (*pb.SetPlacementMapResponse, error) {
	s.mapMu.Lock()
	defer s.mapMu.Unlock()
	cur := s.pmap.Load()
	switch {
	case req.Version == cur.Version:
		return &pb.SetPlacementMapResponse{VersionInForce: cur.Version, Accepted: true}, nil
	case req.Version < cur.Version:
		s.log.Warn("rejected stale placement map", "offered", req.Version, "in_force", cur.Version)
		return &pb.SetPlacementMapResponse{VersionInForce: cur.Version, Accepted: false}, nil
	}
	m, err := placement.FromProto(req)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	owned := m.PartitionsFor(s.shardID)
	if err := s.cons.SetPartitions(owned); err != nil {
		return nil, status.Errorf(codes.Internal, "reassign partitions: %v", err)
	}
	s.pmap.Store(m)
	s.metrics.placementVersion.Set(float64(m.Version))
	s.log.Info("placement map installed", "version", m.Version, "mode", m.Mode, "owned", owned)
	return &pb.SetPlacementMapResponse{VersionInForce: m.Version, Accepted: true}, nil
}

// owned returns the partitions this shard holds under the map in force, sorted.
func (s *server) owned() []uint32 {
	return s.cons.Owned()
}

func contains(ps []uint32, p uint32) bool {
	_, ok := slices.BinarySearch(ps, p)
	return ok
}
