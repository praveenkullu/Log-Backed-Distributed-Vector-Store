package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/praveenkullu/vectorstore/internal/index"
)

// RecoveryMode selects how a replica rebuilds its index on start (F3 compares the two).
type RecoveryMode string

const (
	// FullReplay re-applies every owned partition from offset 0 into an empty index.
	FullReplay RecoveryMode = "full"
	// CheckpointTail loads the newest checkpoint and replays only the log after it. With no
	// checkpoint on disk it falls back to FullReplay.
	CheckpointTail RecoveryMode = "checkpoint"
)

// ModeFor is the recovery mode implied by VS_CHECKPOINT_INTERVAL_SEC: 0 disables checkpoints,
// so recovery is a full replay; anything else recovers from the newest checkpoint.
func ModeFor(checkpointInterval time.Duration) RecoveryMode {
	if checkpointInterval == 0 {
		return FullReplay
	}
	return CheckpointTail
}

type Options struct {
	Partitions         []uint32      // owned partitions
	BatchSize          int           // VS_INSERT_BATCH_SIZE
	CheckpointInterval time.Duration // VS_CHECKPOINT_INTERVAL_SEC; 0 disables
	Checkpoints        *Checkpoints  // required unless CheckpointInterval is 0
	Logger             *slog.Logger
	// ObserveApply, if set, is called with the duration of every applied fetch (metrics).
	ObserveApply func(time.Duration)
}

// RecoveryInfo describes what Recover did; F3 and the shard's logs report it.
type RecoveryInfo struct {
	Mode       RecoveryMode
	Checkpoint string           // directory loaded; empty for a full replay
	Start      map[uint32]int64 // offsets consumption resumes from
	LoadTime   time.Duration    // time spent in Index.Load
}

// Consumer applies a replica's owned partitions to its index on one goroutine (Run). Index
// writes and checkpoints hold mu; searches may run concurrently with them, because the index
// implementations in this repo allow it (the shard decides; see RLocker).
type Consumer struct {
	src     Source
	idx     index.Index
	opts    Options
	log     *slog.Logger
	applier *Applier

	mu             sync.RWMutex
	owned          map[uint32]bool
	offsets        atomic.Pointer[Offsets] // swapped, never locked by mu, so reads never wait on an apply
	lastCheckpoint time.Time
}

func New(src Source, idx index.Index, opts Options) (*Consumer, error) {
	if opts.BatchSize <= 0 {
		return nil, fmt.Errorf("consumer: batch size must be positive, got %d", opts.BatchSize)
	}
	if opts.CheckpointInterval > 0 && opts.Checkpoints == nil {
		return nil, errors.New("consumer: checkpointing enabled but no Checkpoints given")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	c := &Consumer{src: src, idx: idx, opts: opts, log: opts.Logger, applier: NewApplier(idx, opts.BatchSize)}
	c.owned = map[uint32]bool{}
	for _, p := range opts.Partitions {
		c.owned[p] = true
	}
	c.offsets.Store(NewOffsets(c.zeroOffsets()))
	return c, nil
}

// Recover prepares the index and the start offsets. The index must be empty (a freshly opened
// backend). Call it once, before Run.
func (c *Consumer) Recover(ctx context.Context, mode RecoveryMode) (RecoveryInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	info := RecoveryInfo{Mode: FullReplay, Start: c.zeroOffsets()}
	if mode == CheckpointTail && c.opts.Checkpoints != nil {
		if err := c.opts.Checkpoints.RemoveTemp(); err != nil {
			return info, err
		}
		dir, offs, ok, err := c.opts.Checkpoints.Latest()
		if err != nil {
			return info, err
		}
		if ok {
			t0 := time.Now()
			if err := c.idx.Load(ctx, dir); err != nil {
				return info, fmt.Errorf("consumer: load checkpoint %s: %w", dir, err)
			}
			info = RecoveryInfo{Mode: CheckpointTail, Checkpoint: dir, Start: info.Start, LoadTime: time.Since(t0)}
			for p := range info.Start {
				info.Start[p] = offs[p] // partitions missing from the checkpoint start at 0
			}
		}
	}
	c.offsets.Store(NewOffsets(info.Start))
	c.lastCheckpoint = time.Now()
	if err := c.src.Assign(info.Start); err != nil {
		return info, err
	}
	c.log.Info("recovery prepared", "mode", info.Mode, "checkpoint", info.Checkpoint,
		"load_time", info.LoadTime, "start_total", c.offsets.Load().Total())
	return info, nil
}

// Run consumes and applies until ctx is done (returning nil) or an apply fails (returning the
// error). After an error the replica must stop and recover: offsets were not advanced past the
// failed records, but the index may hold part of them.
func (c *Consumer) Run(ctx context.Context) error {
	for {
		f, err := c.src.Poll(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			// Broker errors (topic not yet created, leader moving) are retried, never fatal.
			c.log.Warn("poll failed; retrying", "err", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}
		if err := c.apply(ctx, f); err != nil {
			c.log.Error("apply failed; replica must recover", "err", err)
			return err
		}
		if c.opts.CheckpointInterval > 0 && time.Since(c.lastCheckpointTime()) >= c.opts.CheckpointInterval {
			if _, _, err := c.Checkpoint(ctx); err != nil {
				// A failed checkpoint loses no data (the log still has it); keep consuming.
				c.log.Error("checkpoint failed", "err", err)
			}
		}
	}
}

func (c *Consumer) apply(ctx context.Context, f Fetch) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	recs := slices.DeleteFunc(f.Records, func(r Record) bool { return !c.owned[r.Partition] })
	t0 := time.Now()
	if err := c.applier.Apply(ctx, recs); err != nil {
		return err
	}
	if c.opts.ObserveApply != nil && len(recs) > 0 {
		c.opts.ObserveApply(time.Since(t0))
	}
	c.offsets.Load().Advance(recs, f.HighWatermarks)
	return nil
}

// Checkpoint writes a checkpoint now (the Shard.Checkpoint RPC, and the periodic timer). It
// blocks index writes while the snapshot is taken.
func (c *Consumer) Checkpoint(ctx context.Context) (dir string, offsets map[uint32]int64, err error) {
	if c.opts.Checkpoints == nil {
		return "", nil, errors.New("consumer: checkpointing is disabled (VS_CHECKPOINT_INTERVAL_SEC=0)")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	offsets = c.offsets.Load().Snapshot()
	t0 := time.Now()
	dir, err = c.opts.Checkpoints.Write(ctx, c.idx, offsets)
	if err != nil {
		return "", nil, err
	}
	c.lastCheckpoint = time.Now()
	c.log.Info("checkpoint written", "dir", dir, "took", time.Since(t0), "total", c.offsets.Load().Total())
	return dir, offsets, nil
}

// SetPartitions changes the owned partitions (a new placement map). Kept partitions continue
// where they are; new ones are replayed from offset 0.
func (c *Consumer) SetPartitions(parts []uint32) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.offsets.Load().Snapshot()
	next := make(map[uint32]int64, len(parts))
	c.owned = map[uint32]bool{}
	for _, p := range parts {
		c.owned[p] = true
		next[p] = cur[p]
	}
	c.offsets.Store(NewOffsets(next))
	return c.src.Assign(next)
}

// AppliedOffsets returns a copy of the per-partition next offsets.
func (c *Consumer) AppliedOffsets() map[uint32]int64 { return c.offsetsRef().Snapshot() }

// MinApplied is the minimum next offset over owned partitions.
func (c *Consumer) MinApplied() int64 { return c.offsetsRef().Min() }

// QueueDepth is records known to the broker but not yet applied (the week-2 gate's measure).
func (c *Consumer) QueueDepth() int64 { return c.offsetsRef().QueueDepth() }

// Owned returns the owned partitions, sorted.
func (c *Consumer) Owned() []uint32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return slices.Sorted(maps.Keys(c.owned))
}

// UnknownDeletes counts deletes skipped because the id was never inserted.
func (c *Consumer) UnknownDeletes() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.applier.UnknownDeletes
}

// RLocker excludes index writes and checkpoints, for a shard whose index cannot search
// concurrently with writes.
func (c *Consumer) RLocker() sync.Locker { return c.mu.RLocker() }

func (c *Consumer) offsetsRef() *Offsets { return c.offsets.Load() }

func (c *Consumer) lastCheckpointTime() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastCheckpoint
}

func (c *Consumer) zeroOffsets() map[uint32]int64 {
	m := make(map[uint32]int64, len(c.owned))
	for p := range c.owned {
		m[p] = 0
	}
	return m
}
