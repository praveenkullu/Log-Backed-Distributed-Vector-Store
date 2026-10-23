package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/praveenkullu/vectorstore/internal/placement"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

// Command is one line of the producer's stdin protocol (see main.go).
type Command struct {
	Op        string    `json:"op"` // "insert" | "delete"
	Namespace string    `json:"ns"`
	IDs       []uint64  `json:"ids,omitempty"`    // explicit ids; vectors are rows of --data
	Start     *uint64   `json:"start,omitempty"`  // or the id range [start, end)
	End       *uint64   `json:"end,omitempty"`    //
	Vector    []float32 `json:"vector,omitempty"` // insert one id with this vector (F2 probes)
}

// Reply is written for every command, in order.
type Reply struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
	N     int    `json:"n"`
	// LastOffsets maps partition -> offset of the last record this command wrote there.
	LastOffsets map[string]int64 `json:"last_offsets,omitempty"`
	// Partition and Offset are set when the command wrote exactly one record.
	Partition *uint32 `json:"partition,omitempty"`
	Offset    *int64  `json:"offset,omitempty"`
}

// Out is one record to append; Writer appends a batch and returns each record's offset.
type Out struct {
	Partition uint32
	Key       []byte
	Value     []byte
}

type Writer interface {
	Write(ctx context.Context, recs []Out) ([]int64, error)
}

type Producer struct {
	placer placement.Placer
	w      Writer
	data   *VecFile // may be nil when every insert carries its vector
	batch  int      // records per Write
}

func (p *Producer) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	enc := json.NewEncoder(out)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var cmd Command
		var rep Reply
		if err := json.Unmarshal(sc.Bytes(), &cmd); err != nil {
			rep = Reply{Error: "bad command: " + err.Error()}
		} else {
			rep = p.Do(ctx, cmd)
		}
		if err := enc.Encode(rep); err != nil {
			return err
		}
		if f, ok := out.(interface{ Flush() error }); ok {
			f.Flush()
		}
	}
	return sc.Err()
}

func (p *Producer) Do(ctx context.Context, cmd Command) Reply {
	ids, err := cmd.ids()
	if err != nil {
		return Reply{Error: err.Error()}
	}
	var op pb.LogRecord_Op
	switch cmd.Op {
	case "insert":
		op = pb.LogRecord_INSERT
	case "delete":
		op = pb.LogRecord_DELETE
	default:
		return Reply{Error: fmt.Sprintf("unknown op %q", cmd.Op)}
	}
	if cmd.Vector != nil && (op != pb.LogRecord_INSERT || len(ids) != 1) {
		return Reply{Error: "vector is only allowed on an insert of exactly one id"}
	}
	rep := Reply{OK: true, LastOffsets: map[string]int64{}}
	for i := 0; i < len(ids); i += p.batch {
		chunk := ids[i:min(i+p.batch, len(ids))]
		recs, err := p.build(op, cmd, chunk)
		if err != nil {
			return Reply{Error: err.Error(), N: rep.N}
		}
		offs, err := p.w.Write(ctx, recs)
		if err != nil {
			return Reply{Error: err.Error(), N: rep.N}
		}
		for j, r := range recs {
			k := strconv.FormatUint(uint64(r.Partition), 10)
			if o, ok := rep.LastOffsets[k]; !ok || offs[j] > o {
				rep.LastOffsets[k] = offs[j]
			}
		}
		rep.N += len(recs)
		if len(ids) == 1 {
			rep.Partition, rep.Offset = &recs[0].Partition, &offs[0]
		}
	}
	return rep
}

func (c Command) ids() ([]uint64, error) {
	switch {
	case len(c.IDs) > 0 && c.Start == nil && c.End == nil:
		return c.IDs, nil
	case len(c.IDs) == 0 && c.Start != nil && c.End != nil && *c.Start <= *c.End:
		out := make([]uint64, 0, *c.End-*c.Start)
		for id := *c.Start; id < *c.End; id++ {
			out = append(out, id)
		}
		return out, nil
	}
	return nil, fmt.Errorf("give either ids or start and end (start <= end)")
}

func (p *Producer) build(op pb.LogRecord_Op, cmd Command, ids []uint64) ([]Out, error) {
	vecs := make([][]float32, len(ids))
	if op == pb.LogRecord_INSERT {
		switch {
		case cmd.Vector != nil:
			vecs[0] = cmd.Vector
		case p.data == nil:
			return nil, fmt.Errorf("insert without a vector needs --data")
		default:
			var err error
			if vecs, err = p.rows(ids); err != nil {
				return nil, err
			}
		}
	}
	now := time.Now().UnixMicro()
	out := make([]Out, len(ids))
	for i, id := range ids {
		var part uint32
		if op == pb.LogRecord_INSERT {
			part = p.placer.Partition(cmd.Namespace, id, vecs[i])
		} else {
			var err error
			if part, err = p.deletePartition(cmd.Namespace, id); err != nil {
				return nil, err
			}
		}
		val, err := marshal(&pb.LogRecord{
			Op: op, Namespace: cmd.Namespace, Id: id, Values: vecs[i],
			ProducedUnixUs: now, PartitionHint: part,
		})
		if err != nil {
			return nil, err
		}
		out[i] = Out{Partition: part, Key: []byte(cmd.Namespace + "|" + strconv.FormatUint(id, 10)), Value: val}
	}
	return out, nil
}

// deletePartition finds where a delete goes: the partition of the id's insert. Hash mode
// computes it from the id; centroid mode recomputes it from the id's vector in --data, which is
// the same vector the insert was placed by (probes are never deleted).
func (p *Producer) deletePartition(ns string, id uint64) (uint32, error) {
	if p.placer.Mode() == placement.ModeHash {
		return p.placer.Partition(ns, id, nil), nil
	}
	if p.data == nil {
		return 0, fmt.Errorf("centroid-mode delete needs --data to find the partition")
	}
	v, err := p.rows([]uint64{id})
	if err != nil {
		return 0, err
	}
	return p.placer.Partition(ns, id, v[0]), nil
}

// rows reads ids from --data, using one read per run of consecutive ids.
func (p *Producer) rows(ids []uint64) ([][]float32, error) {
	out := make([][]float32, 0, len(ids))
	for i := 0; i < len(ids); {
		j := i + 1
		for j < len(ids) && ids[j] == ids[j-1]+1 {
			j++
		}
		if ids[j-1] >= uint64(p.data.Len()) {
			return nil, fmt.Errorf("id %d is past the %d rows of --data", ids[j-1], p.data.Len())
		}
		vs, err := p.data.Range(int(ids[i]), int(ids[j-1])+1)
		if err != nil {
			return nil, err
		}
		out = append(out, vs...)
		i = j
	}
	return out, nil
}
