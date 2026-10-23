"""Results writers and the schema validator (M9). docs/results-schema.md, encoded.

Every run (system or baseline) writes results/<run-id>/ through RunWriter and validates it with
validate_run() at the end. M8 and M11 import this module; a field not listed here does not
exist (changing the schema needs an ADR).
"""

from __future__ import annotations

import json
import math
import os
from typing import Any

INT, FLOAT, STR, BOOL, LIST, OBJ = "int", "float", "str", "bool", "list", "obj"

# file -> {field: (type, nullable)}
SCHEMA: dict[str, dict[str, tuple[str, bool]]] = {
    "steps.jsonl": {
        "step": (INT, False), "op": (STR, False), "n": (INT, False), "live_set": (INT, False),
        "recall_at_10": (FLOAT, True), "coverage": (FLOAT, False), "missing_partitions": (LIST, False),
        "wall_ms": (FLOAT, False), "shards_reachable": (INT, False), "placement_mode": (STR, False),
    },
    "latency.jsonl": {
        "step": (INT, False), "query_idx": (INT, False), "latency_us": (INT, False),
        "shards_touched": (INT, False), "coverage": (FLOAT, False), "degraded": (BOOL, False),
    },
    "freshness.jsonl": {
        "probe_idx": (INT, False), "write_offset": (INT, False), "t_write_us": (INT, False),
        "t_inclusion_us": (INT, True), "t_retrievable_us": (INT, True), "inclusion_lag_us": (INT, True),
        "retrievability_lag_us": (INT, True), "timed_out": (BOOL, False), "insert_rate": (FLOAT, False),
        "graph_size": (INT, False), "tail_buffer": (BOOL, False),
    },
    "recovery.jsonl": {
        "t_us": (INT, False), "mode": (STR, False), "index_size": (INT, False), "applied_offset": (INT, False),
        "target_offset": (INT, False), "recall_at_10": (FLOAT, True), "caught_up": (BOOL, False),
        "recall_target_met": (BOOL, False),
    },
    "events.jsonl": {
        "t_us": (INT, False), "kind": (STR, False), "target": (STR, False), "params": (OBJ, False),
        "backend": (STR, False),
    },
}

# file -> {field: (type, nullable)} that a record may omit (readers treat a missing field as null)
OPTIONAL: dict[str, dict[str, tuple[str, bool]]] = {
    "latency.jsonl": {"recall_at_10": (FLOAT, True)},  # ADR-006: per-query recall, for F4
}

ENUMS = {
    ("steps.jsonl", "op"): {"insert", "delete", "search"},
    # "none" is for baselines, which have no placement (M8 brief, ADR-005).
    ("steps.jsonl", "placement_mode"): {"hash", "centroid", "none"},
    ("recovery.jsonl", "mode"): {"full_replay", "checkpoint_tail"},
    ("events.jsonl", "kind"): {"kill", "restart", "pause", "partition", "delay", "move_partition", "note"},
    ("events.jsonl", "backend"): {"docker_local", "docker_swarm", "netem", "noop"}  # noop: ADR-007,
}

MANIFEST: dict[str, tuple[str, bool]] = {
    "run_id": (STR, False), "figure": (STR, False), "profile": (STR, False), "system": (STR, False),
    "started_utc": (STR, False), "git_sha": (STR, False), "git_dirty": (BOOL, False),
    "dataset": (OBJ, False), "runbook": (OBJ, False), "config": (OBJ, False), "topology": (OBJ, False),
    "hosts": (LIST, False), "network": (OBJ, True), "notes": (STR, False),
}
MANIFEST_OPTIONAL = {"finished_utc": (STR, False)}  # absent if the run aborted
MANIFEST_ENUMS = {
    "figure": {"f1", "f2", "f3", "f4", "f5", "f6", "smoke", "capacity"},
    "profile": {"single", "lan", "cloud"},
    "system": {"system", "baseline_rebuild", "baseline_single_node"},
}
HOST_FIELDS = {"hostname", "role", "cores", "ram_bytes", "disk_type", "kernel", "docker_version"}
HOST_ROLES = {"broker", "router", "shard", "driver", "all"}


class SchemaError(Exception):
    pass


def _check(value: Any, typ: str, nullable: bool, where: str) -> None:
    if value is None:
        if not nullable:
            raise SchemaError(f"{where}: null not allowed")
        return
    ok = {
        INT: isinstance(value, int) and not isinstance(value, bool),
        FLOAT: isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value),
        STR: isinstance(value, str), BOOL: isinstance(value, bool),
        LIST: isinstance(value, list), OBJ: isinstance(value, dict),
    }[typ]
    if not ok:
        raise SchemaError(f"{where}: want {typ}, got {value!r}")


def validate_record(fname: str, rec: dict, where: str) -> None:
    fields, optional = SCHEMA[fname], OPTIONAL.get(fname, {})
    extra, missing = set(rec) - set(fields) - set(optional), set(fields) - set(rec)
    if extra or missing:
        raise SchemaError(f"{where}: unknown fields {sorted(extra)}, missing fields {sorted(missing)}")
    for k, (typ, nullable) in [*fields.items(), *((k, v) for k, v in optional.items() if k in rec)]:
        _check(rec[k], typ, nullable, f"{where}.{k}")
        allowed = ENUMS.get((fname, k))
        if allowed is not None and rec[k] not in allowed:
            raise SchemaError(f"{where}.{k}: {rec[k]!r} not in {sorted(allowed)}")


def validate_manifest(m: dict, where: str = "manifest.json") -> None:
    allowed = set(MANIFEST) | set(MANIFEST_OPTIONAL)
    if set(m) - allowed:
        raise SchemaError(f"{where}: unknown fields {sorted(set(m) - allowed)}")
    for k, (typ, nullable) in MANIFEST.items():
        if k not in m:
            raise SchemaError(f"{where}: missing {k}")
        _check(m[k], typ, nullable, f"{where}.{k}")
    if "finished_utc" in m:
        _check(m["finished_utc"], STR, False, f"{where}.finished_utc")
    for k, allowed_vals in MANIFEST_ENUMS.items():
        if m[k] not in allowed_vals:
            raise SchemaError(f"{where}.{k}: {m[k]!r} not in {sorted(allowed_vals)}")
    for key in ("name", "slice_size", "dim", "metric"):
        if key not in m["dataset"]:
            raise SchemaError(f"{where}.dataset: missing {key}")
    for key in ("path", "sha256", "steps"):
        if key not in m["runbook"]:
            raise SchemaError(f"{where}.runbook: missing {key}")
    for key in ("shards", "replication_factor", "partitions", "placement_mode"):
        if key not in m["topology"]:
            raise SchemaError(f"{where}.topology: missing {key}")
    if not m["hosts"]:
        raise SchemaError(f"{where}.hosts: at least one host is mandatory (captions name the hardware)")
    for i, h in enumerate(m["hosts"]):
        if set(h) != HOST_FIELDS:
            raise SchemaError(f"{where}.hosts[{i}]: want fields {sorted(HOST_FIELDS)}, got {sorted(h)}")
        if h["role"] not in HOST_ROLES:
            raise SchemaError(f"{where}.hosts[{i}].role: {h['role']!r}")


def read_jsonl(path: str) -> list[dict]:
    """Reads records, tolerating a partial last line (a killed run is still usable)."""
    out = []
    lines = open(path, encoding="utf-8").read().split("\n")
    for i, line in enumerate(lines):
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            if i == len(lines) - 1:  # unterminated final line: the writer was killed mid-write
                break
            raise SchemaError(f"{path}:{i + 1}: not JSON")
    return out


def validate_run(run_dir: str) -> None:
    """Raises SchemaError on the first problem. Call at the end of every run: fail loudly."""
    mpath = os.path.join(run_dir, "manifest.json")
    if not os.path.exists(mpath):
        raise SchemaError(f"{run_dir}: manifest.json is mandatory")
    m = json.load(open(mpath))
    validate_manifest(m)
    if m["run_id"] != os.path.basename(os.path.normpath(run_dir)):
        raise SchemaError(f"{run_dir}: run_id {m['run_id']!r} does not match the directory name")
    for fname in SCHEMA:
        path = os.path.join(run_dir, fname)
        if os.path.exists(path):
            for i, rec in enumerate(read_jsonl(path)):
                validate_record(fname, rec, f"{fname}:{i + 1}")
    for name in os.listdir(run_dir):
        if name not in SCHEMA and name not in ("manifest.json", "driver.log"):
            raise SchemaError(f"{run_dir}: unexpected file {name}")


class RunWriter:
    """Line-buffered JSONL writers for one run directory. Records are validated as written."""

    def __init__(self, run_dir: str) -> None:
        self.dir = run_dir
        os.makedirs(run_dir, exist_ok=False)
        self._files: dict[str, Any] = {}

    def write(self, fname: str, rec: dict) -> None:
        validate_record(fname, rec, fname)
        f = self._files.get(fname)
        if f is None:
            f = self._files[fname] = open(os.path.join(self.dir, fname), "a", encoding="utf-8", buffering=1)
        f.write(json.dumps(rec, separators=(",", ":")) + "\n")

    def manifest(self, m: dict) -> None:
        validate_manifest(m)
        tmp = os.path.join(self.dir, "manifest.json.tmp")
        with open(tmp, "w") as f:
            json.dump(m, f, indent=2)
        os.replace(tmp, os.path.join(self.dir, "manifest.json"))

    def close(self) -> None:
        for f in self._files.values():
            f.close()
        self._files.clear()
