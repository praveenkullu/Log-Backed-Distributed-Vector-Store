// Package consumer turns the log into index state (M3): it consumes a shard replica's owned
// partitions, applies records to an index.Index in batches, tracks applied offsets per
// partition, writes atomic checkpoints, and recovers by full replay or checkpoint + tail.
//
// Replicas are independent state machines fed by the log; there is no protocol between them.
package consumer

import "context"

// Record is one log record as delivered by a Source.
type Record struct {
	Partition uint32
	Offset    int64
	Value     []byte // a protobuf-encoded vectorstore.v1.LogRecord
}

// Fetch is one Poll's worth of records, in offset order within each partition.
type Fetch struct {
	Records []Record
	// HighWatermarks holds, for each partition seen in this fetch, the offset one past the last
	// record the broker had. Used for queue depth; may be empty.
	HighWatermarks map[uint32]int64
}

// Source delivers records from a fixed set of partitions. The Kafka implementation is in
// kafka.go; consumer/fake has an in-memory one for tests.
type Source interface {
	// Assign replaces the consumed partitions; start maps each partition to the next offset to
	// read. It must be called before the first Poll.
	Assign(start map[uint32]int64) error
	// Poll blocks until records are available or ctx is done.
	Poll(ctx context.Context) (Fetch, error)
	Close()
}
