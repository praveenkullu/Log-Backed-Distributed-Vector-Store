package consumer

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ADR-009: the fetch bounds reach the client. Creating a client does not dial the broker.
func TestKafkaSourceFetchBounds(t *testing.T) {
	src, err := NewKafkaSource([]string{"redpanda:9092"}, "vectors", "shard-0-r0", 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for _, c := range []struct {
		name string
		opt  any
		want int32
	}{
		{"FetchMaxBytes", kgo.FetchMaxBytes, 8 << 20},
		{"FetchMaxPartitionBytes", kgo.FetchMaxPartitionBytes, 1 << 20},
	} {
		if got := src.client.OptValue(c.opt); got != c.want {
			t.Errorf("%s = %v, want %d", c.name, got, c.want)
		}
	}
	if got := src.client.OptValue(kgo.MaxConcurrentFetches); got != 2 {
		t.Errorf("MaxConcurrentFetches = %v, want 2", got)
	}
}
