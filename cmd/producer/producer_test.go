package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/praveenkullu/vectorstore/internal/consumer"
	cfake "github.com/praveenkullu/vectorstore/internal/consumer/fake"
	"github.com/praveenkullu/vectorstore/internal/index"
	ifake "github.com/praveenkullu/vectorstore/internal/index/fake"
	"github.com/praveenkullu/vectorstore/internal/placement"
)

const dim = 4

// rowVec is the vector stored at row i of the test files.
func rowVec(i int) []float32 { return []float32{float32(i), float32(i) / 2, 1, -1} }

func writeFbin(t *testing.T, n int) string {
	path := filepath.Join(t.TempDir(), "base.fbin")
	var b bytes.Buffer
	binary.Write(&b, binary.LittleEndian, [2]uint32{uint32(n), dim})
	for i := 0; i < n; i++ {
		binary.Write(&b, binary.LittleEndian, rowVec(i))
	}
	os.WriteFile(path, b.Bytes(), 0o644)
	return path
}

func writeFvecs(t *testing.T, n int) string {
	path := filepath.Join(t.TempDir(), "base.fvecs")
	var b bytes.Buffer
	for i := 0; i < n; i++ {
		binary.Write(&b, binary.LittleEndian, int32(dim))
		binary.Write(&b, binary.LittleEndian, rowVec(i))
	}
	os.WriteFile(path, b.Bytes(), 0o644)
	return path
}

func TestVecFileFormats(t *testing.T) {
	for _, path := range []string{writeFbin(t, 50), writeFvecs(t, 50)} {
		v, err := OpenVecFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if v.Len() != 50 || v.Dim() != dim {
			t.Fatalf("%s: len %d dim %d", path, v.Len(), v.Dim())
		}
		rows, err := v.Range(10, 13)
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range rows {
			for j := range r {
				if r[j] != rowVec(10 + i)[j] {
					t.Fatalf("%s: row %d = %v", path, 10+i, r)
				}
			}
		}
		if _, err := v.Range(45, 51); err == nil {
			t.Fatalf("%s: reading past the end must fail", path)
		}
		v.Close()
	}
}

// logWriter appends to an in-memory log, standing in for Kafka.
type logWriter struct{ log *cfake.Log }

func (w logWriter) Write(_ context.Context, recs []Out) ([]int64, error) {
	offs := make([]int64, len(recs))
	for i, r := range recs {
		offs[i] = w.log.Append(r.Partition, r.Value)
	}
	return offs, nil
}

func newProducer(t *testing.T, placer placement.Placer, log *cfake.Log) *Producer {
	data, err := OpenVecFile(writeFbin(t, 200))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { data.Close() })
	return &Producer{placer: placer, w: logWriter{log}, data: data, batch: 7}
}

func TestProtocol(t *testing.T) {
	log := cfake.NewLog()
	p := newProducer(t, placement.NewHash(8), log)
	in := strings.Join([]string{
		`{"op":"insert","ns":"default","start":0,"end":100}`,
		`{"op":"insert","ns":"probe","ids":[7],"vector":[9,9,9,9]}`,
		`{"op":"delete","ns":"default","ids":[3]}`,
		`{"op":"upsert","ns":"default","ids":[1]}`,
		`{"op":"insert","ns":"default","ids":[500]}`,
		`not json`,
	}, "\n")
	var out bytes.Buffer
	if err := p.Serve(context.Background(), strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	var reps []Reply
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var r Reply
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		reps = append(reps, r)
	}
	if len(reps) != 6 {
		t.Fatalf("want one reply per command, got %d", len(reps))
	}
	if !reps[0].OK || reps[0].N != 100 || len(reps[0].LastOffsets) == 0 {
		t.Fatalf("bulk insert: %+v", reps[0])
	}
	if !reps[1].OK || reps[1].Partition == nil || reps[1].Offset == nil {
		t.Fatalf("probe insert must report its partition and offset: %+v", reps[1])
	}
	if want := placement.NewHash(8).Partition("probe", 7, nil); *reps[1].Partition != want {
		t.Fatalf("probe placed in %d, hash says %d", *reps[1].Partition, want)
	}
	if !reps[2].OK || *reps[2].Partition != placement.NewHash(8).Partition("default", 3, nil) {
		t.Fatalf("delete must go to the insert's partition: %+v", reps[2])
	}
	for i, want := range []string{"unknown op", "past the 200 rows", "bad command"} {
		if r := reps[3+i]; r.OK || !strings.Contains(r.Error, want) {
			t.Fatalf("reply %d: want error containing %q, got %+v", 3+i, want, r)
		}
	}
}

// The producer's output is what the consumer expects: produce through the in-memory log, run
// a replica, and find every vector in the partition placement chose.
func TestProducedRecordsRoundTripThroughConsumer(t *testing.T) {
	for _, mode := range []string{"hash", "centroid"} {
		t.Run(mode, func(t *testing.T) {
			var placer placement.Placer = placement.NewHash(4)
			if mode == "centroid" {
				c, err := placement.NewCentroid([][]float32{rowVec(0), rowVec(60), rowVec(120), rowVec(180)}, "l2")
				if err != nil {
					t.Fatal(err)
				}
				placer = c
			}
			log := cfake.NewLog()
			p := newProducer(t, placer, log)
			end := uint64(200)
			if rep := p.Do(context.Background(), Command{Op: "insert", Namespace: "default", Start: new(uint64), End: &end}); !rep.OK {
				t.Fatal(rep.Error)
			}
			if rep := p.Do(context.Background(), Command{Op: "delete", Namespace: "default", IDs: []uint64{150}}); !rep.OK {
				t.Fatal(rep.Error)
			}
			idx, _ := ifake.New(dim, ifake.L2, 1000)
			c, err := consumer.New(log.Source(0), idx, consumer.Options{Partitions: []uint32{0, 1, 2, 3}, BatchSize: 16})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Recover(context.Background(), consumer.FullReplay); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error)
			go func() { done <- c.Run(ctx) }()
			for deadline := time.Now().Add(5 * time.Second); c.AppliedOffsets()[0]+c.AppliedOffsets()[1]+c.AppliedOffsets()[2]+c.AppliedOffsets()[3] < 201; {
				if time.Now().After(deadline) {
					t.Fatalf("not caught up: %v", c.AppliedOffsets())
				}
				time.Sleep(time.Millisecond)
			}
			cancel()
			<-done
			if c.UnknownDeletes() != 0 {
				t.Fatal("the delete went to a different partition than its insert")
			}
			for _, id := range []uint64{0, 77, 199, 150} {
				part := placer.Partition("default", id, rowVec(int(id)))
				got, err := idx.Search(context.Background(), index.PartitionNamespace("default", part), rowVec(int(id)), 1, 0)
				if err != nil {
					t.Fatal(err)
				}
				found := len(got) == 1 && got[0].ID == id && math.Abs(float64(got[0].Distance)) == 0
				if found != (id != 150) {
					t.Fatalf("id %d in partition %d: got %v", id, part, got)
				}
			}
		})
	}
}

// ProduceSync reports results in acknowledgement order; offsets must still follow the records.
func TestOffsetsInOrderMatchesByRecord(t *testing.T) {
	krs := []*kgo.Record{{Partition: 37}, {Partition: 1}, {Partition: 37}}
	krs[0].Offset, krs[1].Offset, krs[2].Offset = 9, 10, 11
	res := kgo.ProduceResults{{Record: krs[1]}, {Record: krs[2]}, {Record: krs[0]}}
	got := offsetsInOrder(krs, res)
	if want := []int64{9, 10, 11}; !slices.Equal(got, want) {
		t.Fatalf("offsets %v, want %v", got, want)
	}
}
