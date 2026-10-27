"""Shared plotting code (M11): loading results/, percentiles, captions and style.

Plots read results/<run-id>/ (docs/results-schema.md) and write paper/figures/. They never write
to results/. The schema itself is encoded once, in driverlib/writers.py; this module adds the
reading side: column extraction that fails with a message naming the run, file, line and field
instead of a KeyError.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Callable, Iterable

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker  # noqa: E402
import numpy as np  # noqa: E402

EVAL = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROOT = os.path.dirname(EVAL)
if EVAL not in sys.path:
    sys.path.insert(0, EVAL)
from driverlib import writers  # noqa: E402

SchemaError = writers.SchemaError
PERCENTILES = (50, 99, 99.9)
PCT_NAMES = ("p50", "p99", "p999")
MIN_RUNS = 3  # PROJECT_PLAN §7.2: at least three runs per point

# Reference categorical palette (dataviz skill), assigned by entity, never by rank.
BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN, VIOLET, RED = (
    "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948")
INK, INK2, MUTED, GRID = "#0b0b0b", "#52514e", "#8a8984", "#e4e3df"
PLACEMENT_COLOR = {"hash": BLUE, "centroid": ORANGE}
MODE_COLOR = {"full_replay": BLUE, "checkpoint_tail": ORANGE}
PROFILE_NAME = {"single": "Profile S", "lan": "Profile L", "cloud": "Profile C"}


def style() -> None:
    plt.rcParams.update({
        "figure.dpi": 150, "savefig.dpi": 300, "savefig.bbox": "tight",
        "font.size": 8, "axes.titlesize": 9, "axes.labelsize": 8, "legend.fontsize": 7,
        "xtick.labelsize": 7, "ytick.labelsize": 7,
        "axes.edgecolor": MUTED, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
        "lines.linewidth": 1.5, "lines.markersize": 4, "legend.frameon": False,
        "pdf.fonttype": 42, "ps.fonttype": 42,
    })


# ---------------------------------------------------------------------------------------------
# Loading


@dataclass
class Run:
    dir: str
    manifest: dict
    _cache: dict = field(default_factory=dict, repr=False)

    @property
    def id(self) -> str:
        return self.manifest["run_id"]

    @property
    def profile(self) -> str:
        return self.manifest["profile"]

    @property
    def system(self) -> str:
        return self.manifest["system"]

    def has(self, fname: str) -> bool:
        return os.path.exists(os.path.join(self.dir, fname))

    def path(self, fname: str) -> str:
        path = os.path.join(self.dir, fname)
        if not os.path.exists(path):
            raise SchemaError(f"{self.id}: {fname} is missing; this figure needs it")
        return path

    def records(self, fname: str) -> list[dict]:
        """Every record of a small file (events, recovery, freshness, steps), cached."""
        if fname not in self._cache:
            self._cache[fname] = [rec for _, rec in iter_jsonl(self.path(fname))]
        return self._cache[fname]

    def columns(self, fname: str, fields: Iterable[str], optional: Iterable[str] = (),
                where: Callable[[dict], bool] | None = None) -> dict[str, np.ndarray]:
        """Required fields must be present on every record (null allowed where the schema allows
        it; it comes back as NaN for numbers). Optional fields that are absent read as null.
        Integer fields stay exact (int64) unless they hold nulls. Streams the file, so a 75 MB
        latency.jsonl never sits in memory as dicts; the result is cached."""
        fields, optional = list(fields), list(optional)
        key = (fname, tuple(fields), tuple(optional), where)
        if key in self._cache:
            return self._cache[key]
        cols: dict[str, list] = {f: [] for f in fields + optional}
        recs = ((i, r) for i, r in enumerate(self._cache[fname], 1)) if fname in self._cache \
            else iter_jsonl(self.path(fname))
        for line, rec in recs:
            if where is not None and not where(rec):
                continue
            for f in fields:
                if f not in rec:
                    raise SchemaError(f"{self.id}/{fname}:{line}: required field {f!r} is missing")
                cols[f].append(rec[f])
            for f in optional:
                cols[f].append(rec.get(f))
        out = self._cache[key] = {f: _array(v) for f, v in cols.items()}
        return out


def iter_jsonl(path: str):
    """(line number, record) pairs; a partial last line is tolerated (schema rule 1)."""
    with open(path, encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                yield i, json.loads(line)
            except json.JSONDecodeError:
                if line.endswith("\n"):
                    raise SchemaError(f"{path}:{i}: not JSON") from None
                return  # unterminated final line: the writer was killed mid-write


def _array(values: list) -> np.ndarray:
    if values and all(isinstance(v, bool) for v in values):
        return np.array(values, dtype=bool)
    if values and all(isinstance(v, int) and not isinstance(v, bool) for v in values):
        return np.array(values, dtype=np.int64)
    if all(v is None or (isinstance(v, (int, float)) and not isinstance(v, bool)) for v in values):
        return np.array([np.nan if v is None else v for v in values], dtype=float)
    return np.array(values, dtype=object)


def load_runs(paths: Iterable[str], figure: str | Iterable[str], profile: str | None = None,
              include_partial: bool = False) -> list[Run]:
    """Every run directory under `paths` (a results root, or run directories themselves) whose
    manifest names one of `figure`. Manifests are validated; unfinished runs are skipped unless
    include_partial."""
    figures = {figure} if isinstance(figure, str) else set(figure)
    dirs: list[str] = []
    for p in paths:
        if os.path.exists(os.path.join(p, "manifest.json")):
            dirs.append(p)
        elif os.path.isdir(p):
            dirs += sorted(os.path.join(p, d) for d in os.listdir(p)
                           if os.path.exists(os.path.join(p, d, "manifest.json")))
        else:
            raise SchemaError(f"{p}: not a results directory")
    runs = []
    for d in dirs:
        with open(os.path.join(d, "manifest.json")) as f:
            m = json.load(f)
        writers.validate_manifest(m, f"{d}/manifest.json")
        if m["figure"] not in figures or (profile and m["profile"] != profile):
            continue
        if "finished_utc" not in m and not include_partial:
            warn(f"skipping unfinished run {m['run_id']} (--include-partial to plot it)")
            continue
        if m["git_dirty"]:
            warn(f"{m['run_id']} ran from a dirty worktree")
        runs.append(Run(d, m))
    return runs


def warn(msg: str) -> None:
    print(f"warning: {msg}", file=sys.stderr)


def group(runs: Iterable[Run], key: Callable[[Run], tuple]) -> dict[tuple, list[Run]]:
    out: dict[tuple, list[Run]] = defaultdict(list)
    for r in runs:
        out[key(r)].append(r)
    return dict(sorted(out.items(), key=lambda kv: tuple((0, x, "") if isinstance(x, (int, float)) else (1, 0, str(x))
                                                         for x in kv[0])))


# ---------------------------------------------------------------------------------------------
# Statistics


def percentiles(samples: np.ndarray) -> dict[str, float]:
    """p50/p99/p999 of raw samples (never of pre-aggregated values)."""
    s = np.asarray(samples, dtype=float)
    s = s[~np.isnan(s)]
    if s.size == 0:
        return {n: float("nan") for n in PCT_NAMES}
    return dict(zip(PCT_NAMES, (float(v) for v in np.percentile(s, PERCENTILES))))


def spread(per_run: Iterable[float]) -> tuple[float, float, float]:
    """(median, min, max) across runs: the point and its spread."""
    v = np.asarray([x for x in per_run if x is not None and not np.isnan(x)], dtype=float)
    if v.size == 0:
        return float("nan"), float("nan"), float("nan")
    return float(np.median(v)), float(v.min()), float(v.max())


def errbar(points: list[tuple[float, float, float]]) -> tuple[np.ndarray, np.ndarray]:
    """Medians and matplotlib's asymmetric yerr from spread() tuples."""
    med = np.array([p[0] for p in points])
    return med, np.array([med - [p[1] for p in points], [p[2] for p in points] - med])


def check_runs(n: int, what: str) -> None:
    if n < MIN_RUNS:
        warn(f"{what}: {n} run(s); PROJECT_PLAN §7.2 needs at least {MIN_RUNS} per point")


# ---------------------------------------------------------------------------------------------
# Captions: built from manifest.profile, hosts and topology so none is ever hand-typed.


def _hosts(hosts: list[dict]) -> str:
    """Distinct machine shapes; a disk type seen from inside a container ("unknown") defers to
    the same shape's known one."""
    disks: dict[tuple, set] = defaultdict(set)
    for h in hosts:
        disks[(h["cores"], h["ram_bytes"] // 2**30)].add(h["disk_type"])
    out = []
    for (cores, gib), d in sorted(disks.items()):
        known = sorted(d - {"unknown", ""})
        out.append(f"{cores} cores, {gib} GB RAM, {'/'.join(known) if known else 'disk type unknown'}")
    return "; ".join(out)


def hardware(runs: list[Run]) -> str:
    """The hardware sentence for one profile's runs."""
    profile = runs[0].profile
    hosts = [h for r in runs for h in r.manifest["hosts"]]
    if profile == "single":
        where = "one host"
    else:
        machines = {h["hostname"] for h in hosts}
        where = f"{len(machines)} machines"
        net = next((r.manifest["network"] for r in runs if r.manifest["network"]), None)
        if net:
            where += f" over {net.get('link', 'a network')} (RTT p50 {net['rtt_p50_ms']:.2f} ms)"
    return f"{where} ({_hosts(hosts)})"


def topology(r: Run) -> str:
    t = r.manifest["topology"]
    if r.system == "baseline_single_node":
        return "single-node hnswlib"
    if r.system == "baseline_rebuild":
        return "single-node hnswlib rebuilt periodically"
    sim = "simulated " if r.profile == "single" else ""
    return (f"{t['shards']} {sim}shard{'s' if t['shards'] != 1 else ''} × RF {t['replication_factor']}, "
            f"{t['partitions']} partitions, {t['placement_mode']} placement")


def dataset(r: Run) -> str:
    d = r.manifest["dataset"]
    n = d["slice_size"]
    size = f"{n // 1_000_000}M" if n % 1_000_000 == 0 else f"{n // 1000}k" if n % 1000 == 0 else str(n)
    return f"{d['name'].upper()} {size} slice ({d['dim']}-d, {d['metric'].upper()})"


def caption(runs: list[Run], what: str, extra: str = "") -> str:
    """One sentence per profile: profile, hardware, topologies, dataset and run counts."""
    parts = [what.rstrip(".") + "."]
    for profile, rs in group(runs, lambda r: (r.profile,)).items():
        tops = sorted({topology(r) for r in rs if r.system == "system"})
        sys_runs = [r for r in rs if r.system == "system"]
        s = f"{PROFILE_NAME.get(profile[0], profile[0])}: {hardware(rs)}"
        if tops:
            s += "; system: " + "; ".join(tops)
        s += f"; {dataset(rs[0])}; {len(rs)} runs"
        if sys_runs and len(sys_runs) != len(rs):
            s += f" ({len(sys_runs)} system)"
        parts.append(s + ".")
    backends = sorted({e["backend"] for r in runs if r.has("events.jsonl") for e in r.records("events.jsonl")})
    if backends:
        parts.append(f"Faults injected with {', '.join(backends)}.")
    if "noop" in backends:
        parts.append("NOOP BACKEND: harness test, not a real fault; not reportable.")
    if extra:
        parts.append(extra)
    return " ".join(parts)


def noop_mark(fig, runs: list[Run]) -> None:
    """ADR-007: a noop event was never a real fault. Say so on the figure itself."""
    if any(e["backend"] == "noop" for r in runs if r.has("events.jsonl") for e in r.records("events.jsonl")):
        fig.text(0.5, 0.5, "noop faults: harness test", ha="center", va="center", fontsize=20,
                 color=RED, alpha=0.25, rotation=20)


def thousands(axis) -> None:
    """Tick labels as 50k / 1.2M instead of 50000 / 1200000."""
    def fmt(v, _):
        if abs(v) >= 1e6:
            return f"{v / 1e6:g}M"
        return f"{v / 1e3:g}k" if abs(v) >= 1e3 else f"{v:g}"
    axis.set_major_formatter(matplotlib.ticker.FuncFormatter(fmt))


def profile_label(r: Run, multi: bool, label: str) -> str:
    """Rule 4: never mix profiles on one axis unlabelled."""
    return f"{label} [{PROFILE_NAME.get(r.profile, r.profile)}]" if multi else label


# ---------------------------------------------------------------------------------------------
# CLI and output


def parser(doc: str) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=doc.splitlines()[0])
    ap.add_argument("--results", nargs="+", default=[os.path.join(ROOT, "results")],
                    help="results root(s) or run directories")
    ap.add_argument("--out", default=os.path.join(ROOT, "paper", "figures"))
    ap.add_argument("--profile", choices=["single", "lan", "cloud"], help="only runs of this profile")
    ap.add_argument("--include-partial", action="store_true", help="also plot runs without finished_utc")
    return ap


def save(fig, out_dir: str, name: str, cap: str) -> list[str]:
    """Writes <name>.pdf, <name>.png and <name>.caption.txt; returns the paths."""
    os.makedirs(out_dir, exist_ok=True)
    paths = [os.path.join(out_dir, f"{name}.{ext}") for ext in ("pdf", "png")]
    for p in paths:
        fig.savefig(p)
    plt.close(fig)
    cpath = os.path.join(out_dir, f"{name}.caption.txt")
    with open(cpath, "w") as f:
        f.write(cap + "\n")
    return paths + [cpath]


def write_table(out_dir: str, name: str, header: list[str], rows: list[list]) -> str:
    """A CSV of the numbers behind a figure, for the paper's text and tables."""
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"{name}.csv")
    with open(path, "w") as f:
        f.write(",".join(header) + "\n")
        for row in rows:
            f.write(",".join(_fmt(v) for v in row) + "\n")
    return path


def _fmt(v) -> str:
    if isinstance(v, float):
        return "" if np.isnan(v) else f"{v:.6g}"
    return str(v)


def run_main(doc: str, plot: Callable[[list[Run], str], list[str]], figure: str | tuple,
             argv: list[str] | None = None) -> int:
    """Shared entry point: exit 2 with one readable line on a schema problem, never a traceback."""
    args = parser(doc).parse_args(argv)
    style()
    try:
        runs = load_runs(args.results, figure, args.profile, args.include_partial)
        if not runs:
            raise SchemaError(f"no finished {figure} runs under {' '.join(args.results)}")
        for p in plot(runs, args.out):
            print(p)
    except SchemaError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    return 0
