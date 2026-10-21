package consumer_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/praveenkullu/vectorstore/internal/consumer"
	cfake "github.com/praveenkullu/vectorstore/internal/consumer/fake"
	"github.com/praveenkullu/vectorstore/internal/index"
	ifake "github.com/praveenkullu/vectorstore/internal/index/fake"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

const dim = 4

func insert(t testing.TB, log *cfake.Log, p uint32, id uint64, v []float32) int64 {
	t.Helper()
	b, err := proto.Marshal(&pb.LogRecord{Op: pb.LogRecord_INSERT, Namespace: "ns", Id: id, Values: v, PartitionHint: p})
	if err != nil {
		t.Fatal(err)
	}
	return log.Append(p, b)
}

func del(t testing.TB, log *cfake.Log, p uint32, id uint64) int64 {
	t.Helper()
	b, _ := proto.Marshal(&pb.LogRecord{Op: pb.LogRecord_DELETE, Namespace: "ns", Id: id})
	return log.Append(p, b)
}

func vec(r *rand.Rand) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = r.Float32()
	}
	return v
}

type replica struct {
	c      *consumer.Consumer
	idx    *ifake.Index
	cancel context.CancelFunc
	done   chan error
}

func newIndex(t testing.TB, capacity uint64) *ifake.Index {
	x, err := ifake.New(dim, ifake.L2, capacity)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

// start recovers and runs a replica over log in the background.
func start(t *testing.T, log *cfake.Log, idx *ifake.Index, opts consumer.Options, mode consumer.RecoveryMode) (*replica, consumer.RecoveryInfo) {
	t.Helper()
	if opts.BatchSize == 0 {
		opts.BatchSize = 3
	}
	c, err := consumer.New(log.Source(5), idx, opts)
	if err != nil {
		t.Fatal(err)
	}
	info, err := c.Recover(context.Background(), mode)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &replica{c: c, idx: idx, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- c.Run(ctx) }()
	t.Cleanup(func() { r.stop(t) })
	return r, info
}

func (r *replica) stop(t *testing.T) error {
	if r.cancel == nil {
		return nil
	}
	r.cancel()
	r.cancel = nil
	return <-r.done
}

// waitCaughtUp waits until every owned partition has applied the whole log.
func waitCaughtUp(t *testing.T, r *replica, log *cfake.Log) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for p, n := range r.c.AppliedOffsets() {
			if n != log.End(p) {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("replica did not catch up: applied %v", r.c.AppliedOffsets())
}

func search(t *testing.T, idx index.Index, p uint32, q []float32, k int) []index.Neighbor {
	t.Helper()
	got, err := idx.Search(context.Background(), index.PartitionNamespace("ns", p), q, k, 0)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// fill writes n inserts spread over partitions 0..3, with some deletes and re-inserts.
func fill(t *testing.T, log *cfake.Log, seed uint64, n int) {
	r := rand.New(rand.NewPCG(seed, seed))
	for i := 0; i < n; i++ {
		id := uint64(i)
		p := uint32(id % 4)
		insert(t, log, p, id, vec(r))
		if i%7 == 6 {
			del(t, log, p, id-4) // same partition as id-4
		}
		if i%11 == 10 {
			insert(t, log, uint32((id-8)%4), id-8, vec(r)) // re-insert (replace or revive)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	log := cfake.NewLog()
	r, _ := start(t, log, newIndex(t, 100), consumer.Options{Partitions: []uint32{0, 1}}, consumer.FullReplay)
	off := insert(t, log, 1, 42, []float32{1, 2, 3, 4})
	waitCaughtUp(t, r, log)
	got := search(t, r.idx, 1, []float32{1, 2, 3, 4}, 1)
	if len(got) != 1 || got[0].ID != 42 {
		t.Fatalf("inserted vector not searchable: %v", got)
	}
	if a := r.c.AppliedOffsets()[1]; a != off+1 {
		t.Fatalf("applied offset is the next offset: want %d, got %d", off+1, a)
	}
	if r.c.MinApplied() != 0 {
		t.Fatalf("partition 0 has nothing applied, so the minimum is 0, got %d", r.c.MinApplied())
	}
}

func TestIgnoresUnownedPartitions(t *testing.T) {
	log := cfake.NewLog()
	insert(t, log, 3, 1, []float32{0, 0, 0, 0})
	insert(t, log, 0, 2, []float32{0, 0, 0, 0})
	r, _ := start(t, log, newIndex(t, 100), consumer.Options{Partitions: []uint32{0}}, consumer.FullReplay)
	waitCaughtUp(t, r, log)
	if s, _ := r.idx.Stats(context.Background()); s.Live != 1 {
		t.Fatalf("want only partition 0's vector, live=%d", s.Live)
	}
}

func TestInsertDeleteReinsertLeaksNothing(t *testing.T) {
	log := cfake.NewLog()
	insert(t, log, 0, 7, []float32{0, 0, 0, 0})
	del(t, log, 0, 7)
	insert(t, log, 0, 7, []float32{9, 9, 9, 9})
	r, _ := start(t, log, newIndex(t, 1), consumer.Options{Partitions: []uint32{0}, BatchSize: 10}, consumer.FullReplay)
	waitCaughtUp(t, r, log)
	s, _ := r.idx.Stats(context.Background())
	if s.Live != 1 || s.Tombstoned != 0 {
		t.Fatalf("want exactly one live vector and no tombstone, got %+v", s)
	}
	if got := search(t, r.idx, 0, []float32{9, 9, 9, 9}, 1); got[0].Distance != 0 {
		t.Fatalf("the re-inserted vector must win: %v", got)
	}
}

func TestUnknownDeleteIsCountedNotFatal(t *testing.T) {
	log := cfake.NewLog()
	del(t, log, 0, 99)
	insert(t, log, 0, 1, []float32{0, 0, 0, 0})
	r, _ := start(t, log, newIndex(t, 10), consumer.Options{Partitions: []uint32{0}}, consumer.FullReplay)
	waitCaughtUp(t, r, log)
	if r.c.UnknownDeletes() != 1 {
		t.Fatalf("UnknownDeletes = %d", r.c.UnknownDeletes())
	}
}

func TestAtCapacityStopsAndDoesNotAdvance(t *testing.T) {
	log := cfake.NewLog()
	for i := range 3 {
		insert(t, log, 0, uint64(i), []float32{float32(i), 0, 0, 0})
	}
	r, _ := start(t, log, newIndex(t, 2), consumer.Options{Partitions: []uint32{0}, BatchSize: 10}, consumer.FullReplay)
	select {
	case err := <-r.done:
		r.cancel = nil
		if !errors.Is(err, index.ErrAtCapacity) {
			t.Fatalf("want ErrAtCapacity from Run, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop at capacity")
	}
	if a := r.c.AppliedOffsets()[0]; a != 0 {
		t.Fatalf("offsets must not advance past a failed batch, got %d", a)
	}
}

func TestOffsetsCorrectAfterManySmallFetches(t *testing.T) {
	log := cfake.NewLog()
	fill(t, log, 1, 300)
	r, _ := start(t, log, newIndex(t, 1000), consumer.Options{Partitions: []uint32{0, 1, 2, 3}}, consumer.FullReplay)
	waitCaughtUp(t, r, log)
	for p := uint32(0); p < 4; p++ {
		if r.c.AppliedOffsets()[p] != log.End(p) {
			t.Fatalf("partition %d: applied %d, log end %d", p, r.c.AppliedOffsets()[p], log.End(p))
		}
	}
	if r.c.QueueDepth() != 0 {
		t.Fatalf("caught up, so queue depth must be 0, got %d", r.c.QueueDepth())
	}
}

// equalState compares two replicas' indexes by stats and by search results on every partition.
func equalState(t *testing.T, a, b *ifake.Index) {
	t.Helper()
	sa, _ := a.Stats(context.Background())
	sb, _ := b.Stats(context.Background())
	if sa != sb {
		t.Fatalf("stats differ: %+v vs %+v", sa, sb)
	}
	r := rand.New(rand.NewPCG(9, 9))
	for i := 0; i < 20; i++ {
		q := vec(r)
		for p := uint32(0); p < 4; p++ {
			x, y := search(t, a, p, q, 10), search(t, b, p, q, 10)
			if len(x) != len(y) {
				t.Fatalf("partition %d: %v vs %v", p, x, y)
			}
			for j := range x {
				if x[j] != y[j] {
					t.Fatalf("partition %d: %v vs %v", p, x, y)
				}
			}
		}
	}
}

func TestFullReplayReproducesIndex(t *testing.T) {
	log := cfake.NewLog()
	fill(t, log, 2, 400)
	parts := []uint32{0, 1, 2, 3}
	a, _ := start(t, log, newIndex(t, 1000), consumer.Options{Partitions: parts}, consumer.FullReplay)
	waitCaughtUp(t, a, log)
	b, _ := start(t, log, newIndex(t, 1000), consumer.Options{Partitions: parts, BatchSize: 1}, consumer.FullReplay)
	waitCaughtUp(t, b, log)
	equalState(t, a.idx, b.idx)
}

func TestCheckpointPlusTailMatchesPeer(t *testing.T) {
	log := cfake.NewLog()
	parts := []uint32{0, 1, 2, 3}
	cps := consumer.NewCheckpoints(t.TempDir(), "shard-0-r0")
	opts := consumer.Options{Partitions: parts, CheckpointInterval: time.Hour, Checkpoints: cps}

	fill(t, log, 3, 200)
	a, _ := start(t, log, newIndex(t, 1000), opts, consumer.CheckpointTail)
	waitCaughtUp(t, a, log)
	dir, offs, err := a.c.Checkpoint(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	a.stop(t)
	fill(t, log, 4, 150) // the tail: overwrites and deletes ids from before the checkpoint

	b, info := start(t, log, newIndex(t, 1000), opts, consumer.CheckpointTail)
	if info.Mode != consumer.CheckpointTail || info.Checkpoint != dir {
		t.Fatalf("want recovery from %s, got %+v", dir, info)
	}
	for p, n := range offs {
		if info.Start[p] != n {
			t.Fatalf("partition %d resumes at %d, checkpoint says %d", p, info.Start[p], n)
		}
	}
	waitCaughtUp(t, b, log)
	peer, _ := start(t, log, newIndex(t, 1000), consumer.Options{Partitions: parts}, consumer.FullReplay)
	waitCaughtUp(t, peer, log)
	equalState(t, b.idx, peer.idx)
	for p := range b.c.AppliedOffsets() {
		if b.c.AppliedOffsets()[p] != peer.c.AppliedOffsets()[p] {
			t.Fatalf("offsets differ from peer: %v vs %v", b.c.AppliedOffsets(), peer.c.AppliedOffsets())
		}
	}
}

func TestPeriodicCheckpoint(t *testing.T) {
	log := cfake.NewLog()
	cps := consumer.NewCheckpoints(t.TempDir(), "shard-0-r0")
	r, _ := start(t, log, newIndex(t, 100), consumer.Options{Partitions: []uint32{0}, CheckpointInterval: time.Nanosecond, Checkpoints: cps}, consumer.CheckpointTail)
	insert(t, log, 0, 1, []float32{0, 0, 0, 0})
	waitCaughtUp(t, r, log)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, offs, ok, _ := cps.Latest(); ok && offs[0] == 1 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("no periodic checkpoint at offset 1")
}

// A crash between writing a checkpoint and renaming it leaves a temp directory. Even with a
// complete-looking index and offsets inside, it must never be loaded.
func TestTornCheckpointIsNeverLoaded(t *testing.T) {
	base := t.TempDir()
	cps := consumer.NewCheckpoints(base, "shard-0-r0")
	idx := newIndex(t, 100)
	ctx := context.Background()
	if err := idx.Add(ctx, index.PartitionNamespace("ns", 0), 1, []float32{0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	good, err := cps.Write(ctx, idx, map[uint32]int64{0: 1})
	if err != nil {
		t.Fatal(err)
	}
	torn := filepath.Join(base, "shard-0-r0", ".tmp-crashed")
	if err := os.MkdirAll(torn, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := idx.Snapshot(ctx, torn); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(torn, "offsets.json"), []byte(`{"format":1,"offsets":{"0":999}}`), 0o644)

	dir, offs, ok, err := cps.Latest()
	if err != nil || !ok || dir != good || offs[0] != 1 {
		t.Fatalf("Latest must ignore the torn checkpoint: dir=%s offs=%v ok=%v err=%v", dir, offs, ok, err)
	}
	if err := cps.RemoveTemp(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(torn); !os.IsNotExist(err) {
		t.Fatalf("torn checkpoint not removed: %v", err)
	}
}

type failingSnapshot struct{ *ifake.Index }

func (failingSnapshot) Snapshot(context.Context, string) error { return errors.New("disk full") }

func TestFailedSnapshotLeavesNoCheckpoint(t *testing.T) {
	base := t.TempDir()
	cps := consumer.NewCheckpoints(base, "shard-0-r0")
	if _, err := cps.Write(context.Background(), failingSnapshot{newIndex(t, 10)}, map[uint32]int64{0: 5}); err == nil {
		t.Fatal("want error")
	}
	if _, _, ok, _ := cps.Latest(); ok {
		t.Fatal("a failed snapshot must not produce a checkpoint")
	}
	entries, _ := os.ReadDir(filepath.Join(base, "shard-0-r0"))
	if len(entries) != 0 {
		t.Fatalf("temp directory left behind: %v", entries)
	}
}

func TestCheckpointPruneKeepsTwo(t *testing.T) {
	base := t.TempDir()
	cps := consumer.NewCheckpoints(base, "shard-0-r0")
	idx := newIndex(t, 10)
	for i := int64(1); i <= 4; i++ {
		if _, err := cps.Write(context.Background(), idx, map[uint32]int64{0: i}); err != nil {
			t.Fatal(err)
		}
	}
	entries, _ := os.ReadDir(filepath.Join(base, "shard-0-r0"))
	if len(entries) != 2 {
		t.Fatalf("want 2 checkpoints kept, got %d", len(entries))
	}
	if _, offs, _, _ := cps.Latest(); offs[0] != 4 {
		t.Fatalf("newest checkpoint lost: %v", offs)
	}
}

func TestSetPartitionsReplaysNewPartitionFromZero(t *testing.T) {
	log := cfake.NewLog()
	insert(t, log, 0, 1, []float32{0, 0, 0, 0})
	insert(t, log, 2, 2, []float32{1, 1, 1, 1})
	r, _ := start(t, log, newIndex(t, 10), consumer.Options{Partitions: []uint32{0}}, consumer.FullReplay)
	waitCaughtUp(t, r, log)
	if err := r.c.SetPartitions([]uint32{0, 2}); err != nil {
		t.Fatal(err)
	}
	waitCaughtUp(t, r, log)
	if got := search(t, r.idx, 2, []float32{1, 1, 1, 1}, 1); len(got) != 1 || got[0].ID != 2 {
		t.Fatalf("new partition not replayed: %v", got)
	}
	if o := r.c.Owned(); len(o) != 2 || o[0] != 0 || o[1] != 2 {
		t.Fatalf("Owned = %v", o)
	}
}

func TestModeFor(t *testing.T) {
	if consumer.ModeFor(0) != consumer.FullReplay || consumer.ModeFor(time.Second) != consumer.CheckpointTail {
		t.Fatal("ModeFor")
	}
}
