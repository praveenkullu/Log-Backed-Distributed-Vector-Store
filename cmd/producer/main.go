// Command producer writes LogRecords to the log (M3). It places every vector with M2's Placer,
// so partition logic exists only in Go, and reports the offsets it wrote so the Python driver
// can measure freshness (F2) against them.
//
// It reads JSON commands from stdin, one per line, and writes one JSON reply per command:
//
//	{"op":"insert","ns":"default","start":0,"end":10000}     rows [0, 10000) of --data, id = row
//	{"op":"insert","ns":"default","ids":[5,9]}               rows 5 and 9 of --data
//	{"op":"insert","ns":"probe","ids":[7],"vector":[...]}    one id with an explicit vector
//	{"op":"delete","ns":"default","start":0,"end":500}
//
//	-> {"ok":true,"n":10000,"last_offsets":{"0":155,"1":160,...}}
//	-> {"ok":true,"n":1,"last_offsets":{"12":3},"partition":12,"offset":3}
//
// A record at offset o is searchable once its partition's applied offset is > o (ADR-003).
// Probe vectors carry their own vector, so in centroid mode never delete them: a delete
// recomputes the partition from --data.
//
// With --load N it instead inserts rows [0, N) of --data and exits (smoke tests, the demo).
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/praveenkullu/vectorstore/internal/config"
	"github.com/praveenkullu/vectorstore/internal/placement"
)

func main() {
	data := flag.String("data", "", "dataset vectors (.fbin or .fvecs); row number = id")
	ns := flag.String("ns", "default", "namespace for --load")
	load := flag.Int("load", 0, "insert rows [0, N) of --data and exit")
	batch := flag.Int("batch", 1000, "records per produce call")
	flag.Parse()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(*data, *ns, *load, *batch, logger); err != nil {
		logger.Error("producer failed", "err", err)
		os.Exit(1)
	}
}

func run(dataPath, ns string, load, batch int, logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	placer, err := placement.New(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	p := &Producer{placer: placer, batch: batch}
	if dataPath != "" {
		if p.data, err = OpenVecFile(dataPath); err != nil {
			return err
		}
		defer p.data.Close()
		if p.data.Dim() != cfg.IndexDim {
			return fmt.Errorf("%s has dim %d, VS_INDEX_DIM is %d", dataPath, p.data.Dim(), cfg.IndexDim)
		}
	}
	kw, err := newKafkaWriter(ctx, cfg)
	if err != nil {
		return err
	}
	defer kw.client.Close()
	p.w = kw

	if load > 0 {
		end := uint64(load)
		rep := p.Do(ctx, Command{Op: "insert", Namespace: ns, Start: new(uint64), End: &end})
		if !rep.OK {
			return errors.New(rep.Error)
		}
		logger.Info("loaded", "n", rep.N, "ns", ns, "mode", placer.Mode())
		return nil
	}
	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	return p.Serve(ctx, os.Stdin, out)
}

type kafkaWriter struct {
	client *kgo.Client
	topic  string
}

// newKafkaWriter connects and makes sure the topic exists with VS_PARTITIONS partitions. An
// existing topic with a different partition count is an error: placement would disagree with
// the log.
func newKafkaWriter(ctx context.Context, cfg config.Config) (*kafkaWriter, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.LogBrokers...),
		kgo.DefaultProduceTopic(cfg.LogTopic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerLinger(0),
	)
	if err != nil {
		return nil, err
	}
	adm := kadm.NewClient(cl)
	// CreateTopic reports a per-topic failure, including "already exists", as its error.
	if _, err := adm.CreateTopic(ctx, int32(cfg.Partitions), -1, nil, cfg.LogTopic); err != nil &&
		!errors.Is(err, kerr.TopicAlreadyExists) {
		cl.Close()
		return nil, fmt.Errorf("create topic %s: %w", cfg.LogTopic, err)
	}
	td, err := adm.ListTopics(ctx, cfg.LogTopic)
	if err != nil {
		cl.Close()
		return nil, err
	}
	if n := len(td[cfg.LogTopic].Partitions); n != cfg.Partitions {
		cl.Close()
		return nil, fmt.Errorf("topic %s has %d partitions, VS_PARTITIONS is %d", cfg.LogTopic, n, cfg.Partitions)
	}
	return &kafkaWriter{client: cl, topic: cfg.LogTopic}, nil
}

func (k *kafkaWriter) Write(ctx context.Context, recs []Out) ([]int64, error) {
	krs := make([]*kgo.Record, len(recs))
	for i, r := range recs {
		krs[i] = &kgo.Record{Topic: k.topic, Partition: int32(r.Partition), Key: r.Key, Value: r.Value}
	}
	res := k.client.ProduceSync(ctx, krs...)
	if err := res.FirstErr(); err != nil {
		return nil, err
	}
	return offsetsInOrder(krs, res), nil
}

// offsetsInOrder gives each record its offset. ProduceSync returns results in the order the
// broker acknowledged them, not the order they were passed, so results are matched by record.
func offsetsInOrder(krs []*kgo.Record, res kgo.ProduceResults) []int64 {
	at := make(map[*kgo.Record]int, len(krs))
	for i, r := range krs {
		at[r] = i
	}
	offs := make([]int64, len(krs))
	for _, r := range res {
		offs[at[r.Record]] = r.Record.Offset
	}
	return offs
}

func marshal(m proto.Message) ([]byte, error) { return proto.Marshal(m) }
