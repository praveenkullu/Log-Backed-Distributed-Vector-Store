// Package sidecar implements index.Index over gRPC to the Python hnswlib sidecar (sidecar/),
// which runs as the service sidecar-{i}-r{j} next to its shard (ADR-002).
//
// Open calls Configure, which resets the sidecar to an empty index and returns an instance id
// that every later call carries. If the sidecar restarts or is reconfigured by someone else, all
// calls fail with ErrSidecarReset: the shard must restart and recover rather than keep writing
// into an index that silently lost its state.
package sidecar

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/praveenkullu/vectorstore/internal/index"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// ErrSidecarReset means the sidecar no longer holds the index this client configured.
var ErrSidecarReset = errors.New("sidecar: index was reset or the sidecar restarted")

// Params are the hnswlib parameters, taken from VS_INDEX_* by the caller.
type Params struct {
	Dim            int
	Metric         string
	M              int
	EfConstruction int
	EfSearch       int // used when Search is called with efSearch <= 0
	MaxElements    uint64
}

type Client struct {
	conn     *grpc.ClientConn
	rpc      pb.IndexSidecarClient
	instance string
	params   Params
}

var _ index.Index = (*Client)(nil)

// Open connects to addr and configures a fresh, empty index. It waits for the sidecar to come
// up (the two containers start in no fixed order) for as long as ctx allows.
func Open(ctx context.Context, addr string, p Params) (*Client, error) {
	if addr == "" {
		return nil, errors.New("sidecar: empty address (set VS_SHARD_ID or VS_SIDECAR_ADDR)")
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)))
	if err != nil {
		return nil, fmt.Errorf("sidecar: dial %s: %w", addr, err)
	}
	c := &Client{conn: conn, rpc: pb.NewIndexSidecarClient(conn), params: p}
	resp, err := c.rpc.Configure(ctx, &pb.ConfigureRequest{
		Dim: uint32(p.Dim), Metric: p.Metric, M: uint32(p.M),
		EfConstruction: uint32(p.EfConstruction), MaxElements: p.MaxElements,
	}, grpc.WaitForReady(true))
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("sidecar: configure %s: %w", addr, err)
	}
	c.instance = resp.InstanceId
	return c, nil
}

func (c *Client) Add(ctx context.Context, namespace string, id uint64, vec []float32) error {
	return c.AddBatch(ctx, namespace, []uint64{id}, [][]float32{vec})
}

func (c *Client) AddBatch(ctx context.Context, namespace string, ids []uint64, vecs [][]float32) error {
	if len(ids) != len(vecs) {
		return fmt.Errorf("sidecar: %d ids but %d vectors", len(ids), len(vecs))
	}
	buf := make([]byte, 0, len(vecs)*c.params.Dim*4)
	for i, v := range vecs {
		if len(v) != c.params.Dim {
			return fmt.Errorf("sidecar: vector %d has dim %d, want %d", ids[i], len(v), c.params.Dim)
		}
		buf = appendFloats(buf, v)
	}
	_, err := c.rpc.AddBatch(ctx, &pb.SidecarAddBatchRequest{
		InstanceId: c.instance, Namespace: namespace, Ids: ids, Vectors: buf,
	})
	return mapErr(err)
}

func (c *Client) MarkDelete(ctx context.Context, namespace string, id uint64) error {
	_, err := c.rpc.MarkDelete(ctx, &pb.SidecarMarkDeleteRequest{InstanceId: c.instance, Namespace: namespace, Id: id})
	return mapErr(err)
}

func (c *Client) Search(ctx context.Context, namespace string, query []float32, k int, efSearch int) ([]index.Neighbor, error) {
	if err := c.checkQuery(query, k); err != nil {
		return nil, err
	}
	resp, err := c.rpc.Search(ctx, &pb.SidecarSearchRequest{
		InstanceId: c.instance, Namespace: namespace, Query: appendFloats(nil, query),
		K: uint32(k), EfSearch: uint32(c.ef(efSearch)),
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return neighbors(resp)
}

// SearchMany is index.MultiSearcher: one RPC for all of a shard's partitions (ADR-008).
func (c *Client) SearchMany(ctx context.Context, namespaces []string, query []float32, k int, efSearch int) ([][]index.Neighbor, error) {
	if err := c.checkQuery(query, k); err != nil {
		return nil, err
	}
	resp, err := c.rpc.SearchMany(ctx, &pb.SidecarSearchManyRequest{
		InstanceId: c.instance, Namespaces: namespaces, Query: appendFloats(nil, query),
		K: uint32(k), EfSearch: uint32(c.ef(efSearch)),
	})
	if err != nil {
		return nil, mapErr(err)
	}
	if len(resp.Results) != len(namespaces) {
		return nil, fmt.Errorf("sidecar: %d results for %d namespaces", len(resp.Results), len(namespaces))
	}
	out := make([][]index.Neighbor, len(namespaces))
	for i, r := range resp.Results {
		if out[i], err = neighbors(r); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (c *Client) checkQuery(query []float32, k int) error {
	if len(query) != c.params.Dim {
		return fmt.Errorf("sidecar: query has dim %d, want %d", len(query), c.params.Dim)
	}
	if k <= 0 {
		return fmt.Errorf("sidecar: k must be positive, got %d", k)
	}
	return nil
}

func (c *Client) ef(efSearch int) int {
	if efSearch <= 0 {
		return c.params.EfSearch
	}
	return efSearch
}

func neighbors(resp *pb.SidecarSearchResponse) ([]index.Neighbor, error) {
	if len(resp.Ids) != len(resp.Distances) {
		return nil, fmt.Errorf("sidecar: %d ids but %d distances", len(resp.Ids), len(resp.Distances))
	}
	out := make([]index.Neighbor, len(resp.Ids))
	for i := range out {
		out[i] = index.Neighbor{ID: resp.Ids[i], Distance: resp.Distances[i]}
	}
	return out, nil
}

func (c *Client) Stats(ctx context.Context) (index.Stats, error) {
	resp, err := c.rpc.Stats(ctx, &pb.SidecarStatsRequest{InstanceId: c.instance})
	if err != nil {
		return index.Stats{}, mapErr(err)
	}
	return index.Stats{Live: resp.Live, Tombstoned: resp.Tombstoned, Capacity: resp.Capacity, Dim: int(resp.Dim)}, nil
}

// Snapshot and Load paths are resolved by the sidecar process, so dir must be on a volume both
// containers mount at the same path.
func (c *Client) Snapshot(ctx context.Context, dir string) error {
	_, err := c.rpc.Snapshot(ctx, &pb.SidecarSnapshotRequest{InstanceId: c.instance, Dir: dir})
	return mapErr(err)
}

func (c *Client) Load(ctx context.Context, dir string) error {
	_, err := c.rpc.Load(ctx, &pb.SidecarLoadRequest{InstanceId: c.instance, Dir: dir})
	return mapErr(err)
}

func (c *Client) Close() error { return c.conn.Close() }

// mapErr turns sidecar status codes back into the index package's sentinel errors, keeping the
// sidecar's message.
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	switch st.Code() {
	case codes.ResourceExhausted:
		return fmt.Errorf("%w: %s", index.ErrAtCapacity, st.Message())
	case codes.NotFound:
		return fmt.Errorf("%w: %s", index.ErrNotFound, st.Message())
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %s", ErrSidecarReset, st.Message())
	}
	return err
}

func appendFloats(buf []byte, v []float32) []byte {
	for _, f := range v {
		buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(f))
	}
	return buf
}
