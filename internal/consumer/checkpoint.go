package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/praveenkullu/vectorstore/internal/index"
)

const (
	offsetsFile    = "offsets.json"
	tmpPrefix      = ".tmp-"
	keepCheckpoint = 2
	// Names are "{total applied:020d}-{unix nanos:019d}": lexical order is numeric order, and
	// two checkpoints never share a name even if the owned partitions shrank in between.
	nameLen = 20 + 1 + 19
)

// Checkpoints writes and finds checkpoints under {VS_CHECKPOINT_DIR}/{shard}-r{j}/{offset}-{time}/.
//
// A checkpoint is the index snapshot plus offsets.json, built in a temp directory, fsynced,
// then renamed into place. The rename is the commit point: a directory without the temp prefix
// is complete, and a crash before the rename leaves only a temp directory that is ignored and
// removed. A loadable checkpoint therefore never has offsets that disagree with its index.
type Checkpoints struct {
	base string
}

type checkpointManifest struct {
	Format      int              `json:"format"`
	Offsets     map[string]int64 `json:"offsets"` // partition -> next offset
	CreatedUnix int64            `json:"created_unix"`
}

func NewCheckpoints(checkpointDir, replicaName string) *Checkpoints {
	return &Checkpoints{base: filepath.Join(checkpointDir, replicaName)}
}

// Write snapshots idx consistent with offsets. The caller must hold off index writes for the
// duration (the apply loop calls it between batches).
func (c *Checkpoints) Write(ctx context.Context, idx index.Index, offsets map[uint32]int64) (string, error) {
	if err := os.MkdirAll(c.base, 0o755); err != nil {
		return "", err
	}
	var total int64
	m := checkpointManifest{Format: 1, Offsets: map[string]int64{}, CreatedUnix: time.Now().Unix()}
	for p, n := range offsets {
		m.Offsets[strconv.FormatUint(uint64(p), 10)] = n
		total += n
	}
	tmp, err := os.MkdirTemp(c.base, tmpPrefix)
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp) // no-op after a successful rename
	if err := os.Chmod(tmp, 0o755); err != nil {
		return "", err
	}
	if err := idx.Snapshot(ctx, tmp); err != nil {
		return "", fmt.Errorf("consumer: snapshot: %w", err)
	}
	data, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(tmp, offsetsFile), data, 0o644); err != nil {
		return "", err
	}
	// The index files were written by another process (the sidecar); fsync them all here.
	if err := syncTree(tmp); err != nil {
		return "", err
	}
	final := filepath.Join(c.base, fmt.Sprintf("%020d-%019d", total, time.Now().UnixNano()))
	if err := os.Rename(tmp, final); err != nil {
		return "", err
	}
	if err := syncDir(c.base); err != nil {
		return "", err
	}
	c.prune()
	return final, nil
}

// Latest returns the newest complete checkpoint and its offsets; ok is false if there is none.
func (c *Checkpoints) Latest() (dir string, offsets map[uint32]int64, ok bool, err error) {
	names, err := c.complete()
	if err != nil || len(names) == 0 {
		return "", nil, false, err
	}
	dir = filepath.Join(c.base, names[len(names)-1])
	data, err := os.ReadFile(filepath.Join(dir, offsetsFile))
	if err != nil {
		return "", nil, false, fmt.Errorf("consumer: checkpoint %s: %w", dir, err)
	}
	var m checkpointManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return "", nil, false, fmt.Errorf("consumer: checkpoint %s: %w", dir, err)
	}
	if m.Format != 1 {
		return "", nil, false, fmt.Errorf("consumer: checkpoint %s: unknown format %d", dir, m.Format)
	}
	offsets = make(map[uint32]int64, len(m.Offsets))
	for k, v := range m.Offsets {
		p, err := strconv.ParseUint(k, 10, 32)
		if err != nil {
			return "", nil, false, fmt.Errorf("consumer: checkpoint %s: bad partition %q", dir, k)
		}
		offsets[uint32(p)] = v
	}
	return dir, offsets, true, nil
}

// RemoveTemp deletes leftovers of checkpoints that crashed before their rename.
func (c *Checkpoints) RemoveTemp() error {
	entries, err := os.ReadDir(c.base)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), tmpPrefix) {
			if err := os.RemoveAll(filepath.Join(c.base, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Checkpoints) complete() ([]string, error) {
	entries, err := os.ReadDir(c.base)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() && len(e.Name()) == nameLen && !strings.HasPrefix(e.Name(), tmpPrefix) {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

// prune keeps the newest keepCheckpoint checkpoints. Failures only waste disk, so they are
// ignored.
func (c *Checkpoints) prune() {
	names, err := c.complete()
	if err != nil {
		return
	}
	for i := 0; i < len(names)-keepCheckpoint; i++ {
		os.RemoveAll(filepath.Join(c.base, names[i]))
	}
}

func syncTree(dir string) error {
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return syncDir(path)
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		return f.Sync()
	})
	return err
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
