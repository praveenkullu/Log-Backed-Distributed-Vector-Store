package sidecar_test

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/praveenkullu/vectorstore/internal/index"
	"github.com/praveenkullu/vectorstore/internal/index/indextest"
	"github.com/praveenkullu/vectorstore/internal/index/sidecar"
)

// startSidecar runs sidecar/server.py on a free port with the repo's .venv Python and returns
// its address. Tests skip when that Python cannot import hnswlib (run `make sidecar-deps`).
func startSidecar(t testing.TB) string {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..", "..")
	python := filepath.Join(root, ".venv", "bin", "python")
	if err := exec.Command(python, "-c", "import hnswlib, grpc").Run(); err != nil {
		t.Skipf("no sidecar Python at %s (make sidecar-deps): %v", python, err)
	}
	cmd := exec.Command(python, filepath.Join(root, "sidecar", "server.py"), "--port", "0", "--workers", "4")
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "LISTENING ") {
		t.Fatalf("sidecar did not report its port: %q %v", line, err)
	}
	return "127.0.0.1:" + strings.TrimSpace(strings.TrimPrefix(line, "LISTENING "))
}

func open(t testing.TB, addr string, dim int, capacity uint64) *sidecar.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := sidecar.Open(ctx, addr, sidecar.Params{
		Dim: dim, Metric: "l2", M: 16, EfConstruction: 200, EfSearch: 64, MaxElements: capacity,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestConformance(t *testing.T) {
	// Each index gets its own sidecar process: Configure resets a sidecar, and the suite holds
	// two indexes open at once in the snapshot test.
	indextest.Run(t, indextest.Options{MinRecall: 0.95}, func(t *testing.T, dim int, capacity uint64) index.Index {
		return open(t, startSidecar(t), dim, capacity)
	})
}

func TestReconfigureInvalidatesOldClient(t *testing.T) {
	addr := startSidecar(t)
	a := open(t, addr, 4, 10)
	defer a.Close()
	b := open(t, addr, 4, 10)
	defer b.Close()
	if _, err := a.Stats(context.Background()); !errors.Is(err, sidecar.ErrSidecarReset) {
		t.Fatalf("a stale client must get ErrSidecarReset, got %v", err)
	}
	if _, err := b.Stats(context.Background()); err != nil {
		t.Fatalf("the current client must keep working: %v", err)
	}
}

func TestAtCapacityCarriesSentinel(t *testing.T) {
	c := open(t, startSidecar(t), 2, 1)
	defer c.Close()
	ctx := context.Background()
	if err := c.Add(ctx, "ns", 1, []float32{0, 0}); err != nil {
		t.Fatal(err)
	}
	err := c.Add(ctx, "ns", 2, []float32{1, 1})
	if !errors.Is(err, index.ErrAtCapacity) {
		t.Fatalf("want ErrAtCapacity, got %v", err)
	}
	t.Logf("capacity error as the shard will log it: %v", err)
}

func startSidecarB(b *testing.B) string { return startSidecar(b) }

func openB(b *testing.B, addr string, dim int, capacity uint64) *sidecar.Client {
	return open(b, addr, dim, capacity)
}
