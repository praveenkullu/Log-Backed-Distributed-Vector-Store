package index

import "fmt"

// PartitionNamespace is the index namespace that holds partition p of a user namespace
// (ADR-003): each (namespace, partition) pair is its own HNSW graph, so a shard can search
// exactly the partitions a query names.
func PartitionNamespace(namespace string, partition uint32) string {
	return fmt.Sprintf("%s#%d", namespace, partition)
}
