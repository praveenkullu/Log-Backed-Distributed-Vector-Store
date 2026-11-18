package consumer

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaSource consumes explicitly assigned partitions with no group coordination: offsets are
// the consumer's own state, recorded in checkpoints, because the index lives in the sidecar's
// memory and resuming from broker-committed offsets after a restart would skip records the new
// index never saw. The client ID is the replica name, shard-{i}-r{j}.
type KafkaSource struct {
	topic  string
	client *kgo.Client
}

// fetchMaxBytes bounds what one fetch may return across all assigned partitions, and at most
// maxConcurrentFetches fetches are buffered or in flight at once (ADR-009). franz-go's 50 MB
// default let a replica owning all 64 partitions buffer enough during backlog replay to be
// OOM-killed at a 256 MiB limit.
func NewKafkaSource(brokers []string, topic, clientID string, fetchMaxBytes int) (*KafkaSource, error) {
	opts := append([]kgo.Opt{kgo.SeedBrokers(brokers...), kgo.ClientID(clientID)}, kafkaFetchOpts(fetchMaxBytes)...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("consumer: kafka client: %w", err)
	}
	return &KafkaSource{topic: topic, client: cl}, nil
}

func (s *KafkaSource) Assign(start map[uint32]int64) error {
	// Drop whatever was assigned before, then add the new set at the given offsets.
	s.client.PurgeTopicsFromConsuming(s.topic)
	parts := make(map[int32]kgo.Offset, len(start))
	for p, off := range start {
		parts[int32(p)] = kgo.NewOffset().At(off)
	}
	s.client.AddConsumePartitions(map[string]map[int32]kgo.Offset{s.topic: parts})
	return nil
}

func (s *KafkaSource) Poll(ctx context.Context) (Fetch, error) {
	fs := s.client.PollFetches(ctx)
	if err := ctx.Err(); err != nil {
		return Fetch{}, err
	}
	var errs []error
	fs.EachError(func(t string, p int32, err error) {
		errs = append(errs, fmt.Errorf("%s/%d: %w", t, p, err))
	})
	if len(errs) > 0 {
		return Fetch{}, errors.Join(errs...)
	}
	f := Fetch{HighWatermarks: map[uint32]int64{}}
	fs.EachPartition(func(p kgo.FetchTopicPartition) {
		f.HighWatermarks[uint32(p.Partition)] = p.HighWatermark
		for _, r := range p.Records {
			f.Records = append(f.Records, Record{Partition: uint32(r.Partition), Offset: r.Offset, Value: r.Value})
		}
	})
	return f, nil
}

func (s *KafkaSource) Close() { s.client.Close() }

// maxConcurrentFetches is 2, not 1, so the next fetch is in flight while the previous one is
// being applied (ADR-009 amendment, 2026-11-17): with 1, fetch and apply alternated and full
// replay was about 20% slower. Peak buffered payload is 2 × VS_CONSUMER_FETCH_MAX_BYTES.
const maxConcurrentFetches = 2

// kafkaFetchOpts: the per-partition cap stays at franz-go's 1 MiB default unless the total is
// smaller (it never is: VS_CONSUMER_FETCH_MAX_BYTES is at least 1 MiB).
func kafkaFetchOpts(fetchMaxBytes int) []kgo.Opt {
	part := int32(1 << 20)
	if int32(fetchMaxBytes) < part {
		part = int32(fetchMaxBytes)
	}
	return []kgo.Opt{
		kgo.FetchMaxBytes(int32(fetchMaxBytes)),
		kgo.FetchMaxPartitionBytes(part),
		kgo.MaxConcurrentFetches(maxConcurrentFetches),
	}
}
