package config

import (
	"strings"
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	c, err := LoadFrom(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Profile != "single" || c.Partitions != 64 || c.ShardCount != 4 || c.ReplicationFactor != 2 {
		t.Errorf("unexpected defaults: %+v", c)
	}
	if len(c.LogBrokers) != 1 || c.LogBrokers[0] != "redpanda:9092" {
		t.Errorf("LogBrokers = %v", c.LogBrokers)
	}
	if c.RouterFanoutTimeout != 500*time.Millisecond || c.CheckpointInterval != 300*time.Second {
		t.Errorf("durations: fanout=%v checkpoint=%v", c.RouterFanoutTimeout, c.CheckpointInterval)
	}
	if c.IndexMaxElements != 1_500_000 || c.TailBufferEnabled {
		t.Errorf("index defaults: max=%d tail=%v", c.IndexMaxElements, c.TailBufferEnabled)
	}
}

func TestDumpHasEveryKey(t *testing.T) {
	c, err := LoadFrom(nil)
	if err != nil {
		t.Fatal(err)
	}
	d := c.Dump()
	if len(d) != len(Keys()) || len(d) != 32 {
		t.Fatalf("Dump has %d keys, contract has %d (want 32)", len(d), len(Keys()))
	}
	for _, k := range Keys() {
		if _, ok := d[k]; !ok {
			t.Errorf("Dump missing %s", k)
		}
	}
	if d["VS_SHARD_ID"] != "" || d["VS_PARTITIONS"] != "64" {
		t.Errorf("Dump values: VS_SHARD_ID=%q VS_PARTITIONS=%q", d["VS_SHARD_ID"], d["VS_PARTITIONS"])
	}
}

func TestOverrides(t *testing.T) {
	c, err := LoadFrom([]string{
		"VS_PROFILE=lan",
		"VS_LOG_BROKERS=redpanda-0:9092, redpanda-1:9092",
		"VS_SHARD_ID=shard-3",
		"VS_REPLICA_ID=1",
		"VS_ROUTER_FANOUT_TIMEOUT_MS=250",
		"VS_ROUTER_MIN_COVERAGE=0.75",
		"VS_TAIL_BUFFER_ENABLED=true",
		"PATH=/usr/bin", // non-VS_ variables are ignored
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.Profile != "lan" || len(c.LogBrokers) != 2 || c.LogBrokers[1] != "redpanda-1:9092" {
		t.Errorf("got profile=%s brokers=%v", c.Profile, c.LogBrokers)
	}
	if c.SidecarAddr != "sidecar-3-r1:50100" || c.Dump()["VS_SIDECAR_ADDR"] != "sidecar-3-r1:50100" {
		t.Errorf("sidecar address not derived from shard and replica (ADR-002): %q", c.SidecarAddr)
	}
	if c.ReplicaName() != "shard-3-r1" {
		t.Errorf("ReplicaName = %s", c.ReplicaName())
	}
	if c.RouterFanoutTimeout != 250*time.Millisecond || c.RouterMinCoverage != 0.75 || !c.TailBufferEnabled {
		t.Errorf("got %+v", c)
	}
	if err := c.RequireShard(); err != nil {
		t.Error(err)
	}
	if c.Dump()["VS_ROUTER_FANOUT_TIMEOUT_MS"] != "250" {
		t.Errorf("Dump must record the resolved value")
	}
}

func TestRejects(t *testing.T) {
	for _, kv := range []string{
		"VS_PROFILE=laptop",
		"VS_PARTITIONS=0",
		"VS_PARTITIONS=many",
		"VS_SHARD_ID=shard-0-r1",
		"VS_PLACEMENT_MODE=random",
		"VS_INDEX_BACKEND=faiss",
		"VS_INDEX_MAX_ELEMENTS=0",
		"VS_ROUTER_MIN_COVERAGE=1.5",
		"VS_SHARD_ADDR_TEMPLATE=shard-%d:50051",
		"VS_LOG_BROKERS=,",
		"VS_TAIL_BUFFER_ENABLED=yes please",
		"VS_PARTITION=64", // typo of a real key
		"VS_ROUTER_PROBE=65",
	} {
		if _, err := LoadFrom([]string{kv}); err == nil {
			t.Errorf("%s: want error, got nil", kv)
		} else if !strings.Contains(err.Error(), strings.SplitN(kv, "=", 2)[0]) {
			t.Errorf("%s: error should name the key, got %v", kv, err)
		}
	}
}

func TestExplicitSidecarAddrWins(t *testing.T) {
	c, err := LoadFrom([]string{"VS_SHARD_ID=shard-0", "VS_SIDECAR_ADDR=127.0.0.1:6000"})
	if err != nil {
		t.Fatal(err)
	}
	if c.SidecarAddr != "127.0.0.1:6000" {
		t.Errorf("SidecarAddr = %q", c.SidecarAddr)
	}
}

func TestRequireShard(t *testing.T) {
	c, _ := LoadFrom(nil)
	if err := c.RequireShard(); err == nil {
		t.Fatal("VS_SHARD_ID has no default; RequireShard must fail without it")
	}
}

func TestConsumerFetchMax(t *testing.T) {
	c, err := LoadFrom(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.ConsumerFetchMax != 8<<20 {
		t.Errorf("default VS_CONSUMER_FETCH_MAX_BYTES = %d, want %d", c.ConsumerFetchMax, 8<<20)
	}
	if c, err := LoadFrom([]string{"VS_CONSUMER_FETCH_MAX_BYTES=2097152"}); err != nil || c.ConsumerFetchMax != 2<<20 {
		t.Errorf("override: %v, %d", err, c.ConsumerFetchMax)
	}
	for _, bad := range []string{"1048575", "2147483648", "8m", "-1"} {
		if _, err := LoadFrom([]string{"VS_CONSUMER_FETCH_MAX_BYTES=" + bad}); err == nil {
			t.Errorf("VS_CONSUMER_FETCH_MAX_BYTES=%s accepted", bad)
		}
	}
}
