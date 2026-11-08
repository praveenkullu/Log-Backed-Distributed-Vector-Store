// Package config is the only reader of VS_* environment variables. It implements Contract 3
// of docs/modules/M00-contracts.md: the key table below is frozen, and adding, removing or
// renaming a key needs an ADR in docs/adr/ (ADR-000 rule 4).
//
// No timeout, batch size, limit or address may be hardcoded anywhere else in the tree; read it
// from a Config. Dump feeds manifest.json.config (docs/results-schema.md).
package config

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Config is the resolved, validated configuration. Field comments name the env key.
type Config struct {
	Profile             string        // VS_PROFILE
	LogBrokers          []string      // VS_LOG_BROKERS
	LogTopic            string        // VS_LOG_TOPIC
	Partitions          int           // VS_PARTITIONS
	ShardID             string        // VS_SHARD_ID; empty unless the process is a shard
	ReplicaID           int           // VS_REPLICA_ID
	ShardCount          int           // VS_SHARD_COUNT
	ReplicationFactor   int           // VS_REPLICATION_FACTOR
	PlacementMode       string        // VS_PLACEMENT_MODE
	CentroidsPath       string        // VS_CENTROIDS_PATH
	IndexBackend        string        // VS_INDEX_BACKEND
	SidecarAddr         string        // VS_SIDECAR_ADDR; empty if neither it nor VS_SHARD_ID is set
	IndexDim            int           // VS_INDEX_DIM
	IndexMetric         string        // VS_INDEX_METRIC
	IndexM              int           // VS_INDEX_M
	IndexEfConstruction int           // VS_INDEX_EF_CONSTRUCTION
	IndexEfSearch       int           // VS_INDEX_EF_SEARCH
	IndexMaxElements    uint64        // VS_INDEX_MAX_ELEMENTS
	TailBufferEnabled   bool          // VS_TAIL_BUFFER_ENABLED
	TailBufferMax       int           // VS_TAIL_BUFFER_MAX
	InsertBatchSize     int           // VS_INSERT_BATCH_SIZE
	ConsumerFetchMax    int           // VS_CONSUMER_FETCH_MAX_BYTES (ADR-009)
	CheckpointInterval  time.Duration // VS_CHECKPOINT_INTERVAL_SEC; 0 disables checkpointing
	CheckpointDir       string        // VS_CHECKPOINT_DIR
	ShardAddrTemplate   string        // VS_SHARD_ADDR_TEMPLATE
	RouterAddr          string        // VS_ROUTER_ADDR
	RouterFanoutTimeout time.Duration // VS_ROUTER_FANOUT_TIMEOUT_MS
	RouterMinCoverage   float64       // VS_ROUTER_MIN_COVERAGE
	RouterProbe         int           // VS_ROUTER_PROBE (ADR-004)
	ReplicaSelect       string        // VS_REPLICA_SELECT
	MetricsAddr         string        // VS_METRICS_ADDR
	LogLevel            string        // VS_LOG_LEVEL

	resolved map[string]string
}

// key is one row of the Contract 3 table.
type key struct {
	name  string
	def   string
	apply func(c *Config, v string) error
}

// keys is Contract 3, in table order.
var keys = []key{
	{"VS_PROFILE", "single", setEnum(func(c *Config) *string { return &c.Profile }, "single", "lan", "cloud")},
	{"VS_LOG_BROKERS", "redpanda:9092", func(c *Config, v string) error {
		c.LogBrokers = nil
		for _, b := range strings.Split(v, ",") {
			if b = strings.TrimSpace(b); b != "" {
				c.LogBrokers = append(c.LogBrokers, b)
			}
		}
		if len(c.LogBrokers) == 0 {
			return fmt.Errorf("no brokers in %q", v)
		}
		return nil
	}},
	{"VS_LOG_TOPIC", "vectors", setString(func(c *Config) *string { return &c.LogTopic }, false)},
	{"VS_PARTITIONS", "64", setInt(func(c *Config) *int { return &c.Partitions }, 1)},
	{"VS_SHARD_ID", "", func(c *Config, v string) error {
		if v != "" && !shardIDPattern.MatchString(v) {
			return fmt.Errorf("%q does not match shard-{i}", v)
		}
		c.ShardID = v
		return nil
	}},
	{"VS_REPLICA_ID", "0", setInt(func(c *Config) *int { return &c.ReplicaID }, 0)},
	{"VS_SHARD_COUNT", "4", setInt(func(c *Config) *int { return &c.ShardCount }, 1)},
	{"VS_REPLICATION_FACTOR", "2", setInt(func(c *Config) *int { return &c.ReplicationFactor }, 1)},
	{"VS_PLACEMENT_MODE", "hash", setEnum(func(c *Config) *string { return &c.PlacementMode }, "hash", "centroid")},
	{"VS_CENTROIDS_PATH", "/data/centroids.bin", setString(func(c *Config) *string { return &c.CentroidsPath }, false)},
	{"VS_INDEX_BACKEND", "sidecar", setEnum(func(c *Config) *string { return &c.IndexBackend }, "sidecar", "cgo", "fake")},
	{"VS_SIDECAR_ADDR", "", setString(func(c *Config) *string { return &c.SidecarAddr }, true)}, // resolved after load (ADR-002)
	{"VS_INDEX_DIM", "128", setInt(func(c *Config) *int { return &c.IndexDim }, 1)},
	{"VS_INDEX_METRIC", "l2", setEnum(func(c *Config) *string { return &c.IndexMetric }, "l2", "ip", "cosine")},
	{"VS_INDEX_M", "16", setInt(func(c *Config) *int { return &c.IndexM }, 2)},
	{"VS_INDEX_EF_CONSTRUCTION", "200", setInt(func(c *Config) *int { return &c.IndexEfConstruction }, 1)},
	{"VS_INDEX_EF_SEARCH", "64", setInt(func(c *Config) *int { return &c.IndexEfSearch }, 1)},
	{"VS_INDEX_MAX_ELEMENTS", "1500000", func(c *Config, v string) error {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil || n == 0 {
			return fmt.Errorf("want a positive integer, got %q", v)
		}
		c.IndexMaxElements = n
		return nil
	}},
	{"VS_TAIL_BUFFER_ENABLED", "false", func(c *Config, v string) error {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("want true or false, got %q", v)
		}
		c.TailBufferEnabled = b
		return nil
	}},
	{"VS_TAIL_BUFFER_MAX", "10000", setInt(func(c *Config) *int { return &c.TailBufferMax }, 0)},
	{"VS_INSERT_BATCH_SIZE", "100", setInt(func(c *Config) *int { return &c.InsertBatchSize }, 1)},
	{"VS_CONSUMER_FETCH_MAX_BYTES", "8388608", func(c *Config, v string) error {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1<<20 || n > math.MaxInt32 {
			return fmt.Errorf("want an integer in [1048576, 2147483647], got %q", v)
		}
		c.ConsumerFetchMax = n
		return nil
	}},
	{"VS_CHECKPOINT_INTERVAL_SEC", "300", setDuration(func(c *Config) *time.Duration { return &c.CheckpointInterval }, time.Second)},
	{"VS_CHECKPOINT_DIR", "/data/checkpoints", setString(func(c *Config) *string { return &c.CheckpointDir }, false)},
	{"VS_SHARD_ADDR_TEMPLATE", "shard-%d-r%d:50051", func(c *Config, v string) error {
		if strings.Count(v, "%d") != 2 || strings.Count(v, "%") != 2 {
			return fmt.Errorf("want exactly two %%d verbs (shard, replica), got %q", v)
		}
		c.ShardAddrTemplate = v
		return nil
	}},
	{"VS_ROUTER_ADDR", "router:50052", setString(func(c *Config) *string { return &c.RouterAddr }, false)},
	{"VS_ROUTER_FANOUT_TIMEOUT_MS", "500", setDuration(func(c *Config) *time.Duration { return &c.RouterFanoutTimeout }, time.Millisecond)},
	{"VS_ROUTER_MIN_COVERAGE", "0.0", func(c *Config, v string) error {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f < 0 || f > 1 {
			return fmt.Errorf("want a number in [0, 1], got %q", v)
		}
		c.RouterMinCoverage = f
		return nil
	}},
	{"VS_ROUTER_PROBE", "8", setInt(func(c *Config) *int { return &c.RouterProbe }, 1)},
	{"VS_REPLICA_SELECT", "offset_then_latency", setEnum(func(c *Config) *string { return &c.ReplicaSelect }, "offset_then_latency", "latency", "round_robin")},
	{"VS_METRICS_ADDR", ":9100", setString(func(c *Config) *string { return &c.MetricsAddr }, false)},
	{"VS_LOG_LEVEL", "info", setEnum(func(c *Config) *string { return &c.LogLevel }, "debug", "info", "warn", "error")},
}

// sidecarPort is part of the frozen service naming (ADR-002), not a tunable.
const sidecarPort = 50100

var shardIDPattern = regexp.MustCompile(`^shard-[0-9]+$`)

// Load resolves every key from the process environment, falling back to its default.
func Load() (Config, error) {
	return LoadFrom(os.Environ())
}

// LoadFrom resolves keys from environ ("KEY=value" entries, as os.Environ returns). Any VS_*
// variable that is not in the contract is an error: a typo must not silently fall back to a
// default.
func LoadFrom(environ []string) (Config, error) {
	env := map[string]string{}
	for _, kv := range environ {
		k, v, ok := strings.Cut(kv, "=")
		if ok && strings.HasPrefix(k, "VS_") {
			env[k] = v
		}
	}
	var c Config
	c.resolved = make(map[string]string, len(keys))
	var errs []string
	for _, k := range keys {
		v, ok := env[k.name]
		if !ok {
			v = k.def
		}
		delete(env, k.name)
		if err := k.apply(&c, v); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", k.name, err))
			continue
		}
		c.resolved[k.name] = v
	}
	for k := range env {
		errs = append(errs, fmt.Sprintf("%s: not a contract key (docs/modules/M00-contracts.md, contract 3)", k))
	}
	if len(errs) > 0 {
		slices.Sort(errs)
		return Config{}, fmt.Errorf("config: %s", strings.Join(errs, "; "))
	}
	if c.RouterProbe > c.Partitions {
		return Config{}, fmt.Errorf("config: VS_ROUTER_PROBE (%d) exceeds VS_PARTITIONS (%d)", c.RouterProbe, c.Partitions)
	}
	// ADR-002: the sidecar is the service sidecar-{i}-r{j}, next to shard-{i}-r{j}.
	if c.SidecarAddr == "" && c.ShardID != "" {
		c.SidecarAddr = fmt.Sprintf("sidecar-%s-r%d:%d", strings.TrimPrefix(c.ShardID, "shard-"), c.ReplicaID, sidecarPort)
		c.resolved["VS_SIDECAR_ADDR"] = c.SidecarAddr
	}
	return c, nil
}

// RequireShard checks the keys only a shard process needs; VS_SHARD_ID has no default.
func (c Config) RequireShard() error {
	if c.ShardID == "" {
		return fmt.Errorf("config: VS_SHARD_ID is required for a shard")
	}
	return nil
}

// ReplicaName is "shard-{i}-r{j}": both the shard's service name and its consumer group
// (Contract 4).
func (c Config) ReplicaName() string {
	return fmt.Sprintf("%s-r%d", c.ShardID, c.ReplicaID)
}

// Dump returns every contract key mapped to its resolved string value, for manifest.json.config.
func (c Config) Dump() map[string]string {
	out := make(map[string]string, len(c.resolved))
	for k, v := range c.resolved {
		out[k] = v
	}
	return out
}

// Dump loads the process environment and returns the resolved key map.
func Dump() (map[string]string, error) {
	c, err := Load()
	if err != nil {
		return nil, err
	}
	return c.Dump(), nil
}

// Keys returns the contract key names in table order.
func Keys() []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k.name
	}
	return out
}

func setString(field func(*Config) *string, allowEmpty bool) func(*Config, string) error {
	return func(c *Config, v string) error {
		if v == "" && !allowEmpty {
			return fmt.Errorf("must not be empty")
		}
		*field(c) = v
		return nil
	}
}

func setEnum(field func(*Config) *string, allowed ...string) func(*Config, string) error {
	return func(c *Config, v string) error {
		if !slices.Contains(allowed, v) {
			return fmt.Errorf("want one of %s, got %q", strings.Join(allowed, " | "), v)
		}
		*field(c) = v
		return nil
	}
}

func setInt(field func(*Config) *int, min int) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := strconv.Atoi(v)
		if err != nil || n < min {
			return fmt.Errorf("want an integer >= %d, got %q", min, v)
		}
		*field(c) = n
		return nil
	}
}

func setDuration(field func(*Config) *time.Duration, unit time.Duration) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("want a non-negative integer, got %q", v)
		}
		*field(c) = time.Duration(n) * unit
		return nil
	}
}
