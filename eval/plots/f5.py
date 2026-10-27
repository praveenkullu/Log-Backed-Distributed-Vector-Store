"""F5: fan-out cost vs. shard count at fixed total cores, hash vs. centroid placement.

    python eval/plots/f5.py --results results --out paper/figures

Per run: QPS = queries ÷ summed wall time of its search steps (queries are issued one at a time,
so this is the inverse of mean latency including driver overhead); p50/p99/p999 from raw
latency.jsonl samples; shards touched per query from latency.jsonl. Points are the median across
runs with min–max bars. On Profile S the shards share one host's cores, so the figure states that
this is fan-out cost at fixed total cores, not scaling (M11 brief rule 6).
"""

from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from plots import common as c  # noqa: E402
from plots.common import Run, SchemaError  # noqa: E402

MODES = ("hash", "centroid")
CAVEAT = ("Profile S: all shards share one host's cores, so this is fan-out cost at fixed total cores, "
          "not scaling across machines.")


def measure(r: Run) -> dict:
    steps = r.columns("steps.jsonl", ["op", "n", "wall_ms"])
    search = (steps["op"] == "search") & (steps["n"] > 0)
    wall_s = float(steps["wall_ms"][search].sum()) / 1000
    if wall_s <= 0:
        raise SchemaError(f"{r.id}: no search steps with queries in steps.jsonl")
    lat = r.columns("latency.jsonl", ["latency_us", "shards_touched"])
    return {"qps": float(steps["n"][search].sum()) / wall_s,
            **c.percentiles(lat["latency_us"] / 1000),
            "touched_mean": float(lat["shards_touched"].mean()),
            "touched_p99": float(np.percentile(lat["shards_touched"], 99))}


def plot(runs: list[Run], out: str) -> list[str]:
    for r in runs:
        if r.manifest["topology"]["placement_mode"] not in MODES:
            raise SchemaError(f"{r.id}: placement_mode {r.manifest['topology']['placement_mode']!r}")
    multi = len({r.profile for r in runs}) > 1
    m = {r.id: measure(r) for r in runs}
    fig, (ax_q, ax_l, ax_t) = c.plt.subplots(1, 3, figsize=(8, 2.9))
    rows = []
    for (profile, mi), rs in c.group(runs, lambda r: (r.profile, MODES.index(r.manifest["topology"]["placement_mode"]))
                                     ).items():
        mode = MODES[mi]
        color = c.PLACEMENT_COLOR[mode]
        lab = c.profile_label(rs[0], multi, mode)
        ns = np.array(sorted({r.manifest["topology"]["shards"] for r in rs}))
        by_n = {n: [m[r.id] for r in rs if r.manifest["topology"]["shards"] == n] for n in ns}
        for n, ms in by_n.items():
            c.check_runs(len(ms), f"F5 {lab} N={n}")
            rows.append([profile, mode, int(n), len(ms),
                         *(x for k in ("qps", *c.PCT_NAMES, "touched_mean") for x in c.spread(v[k] for v in ms))])

        def series(key):
            return c.errbar([c.spread(v[key] for v in by_n[n]) for n in ns])

        med, err = series("qps")
        ax_q.errorbar(ns, med, yerr=err, color=color, marker="o", capsize=2, label=lab)
        for key, ls, marker in (("p50", ":", "o"), ("p99", "-", "s"), ("p999", "--", "^")):
            med, err = series(key)
            ax_l.errorbar(ns, med, yerr=err, color=color, marker=marker, ls=ls, capsize=2, mfc="none",
                          label=f"{lab} {key}")
        med, err = series("touched_mean")
        ax_t.errorbar(ns, med, yerr=err, color=color, marker="o", capsize=2, label=lab)
    all_n = sorted({r.manifest["topology"]["shards"] for r in runs})
    for ax in (ax_q, ax_l, ax_t):
        ax.set_xscale("log", base=2)
        ax.set_xticks(all_n, [str(n) for n in all_n])
        ax.minorticks_off()
        ax.set_xlabel("shards (N)")
    ax_q.set_ylabel("queries/s (sequential client)")
    ax_q.set_ylim(bottom=0)
    ax_q.set_title("(a) throughput", loc="left")
    ax_q.legend(fontsize=6)
    ax_l.set_yscale("log")
    ax_l.set_ylabel("latency (ms)")
    ax_l.set_title("(b) p50 / p99 / p999", loc="left")
    ax_l.legend(fontsize=5, ncols=2)
    ax_t.plot(all_n, all_n, color=c.MUTED, ls="--", lw=0.8, label="all N")
    ax_t.set_ylabel("shards touched per query (mean)")
    ax_t.set_ylim(bottom=0)
    ax_t.set_title("(c) fan-out", loc="left")
    ax_t.legend(fontsize=6)
    caveat = CAVEAT if any(r.profile == "single" for r in runs) else ""
    if caveat:
        fig.text(0.5, -0.04, caveat, ha="center", fontsize=7, color=c.INK)
    cap = c.caption(runs, "F5: fan-out cost vs. shard count, hash vs. centroid placement", caveat)
    c.noop_mark(fig, runs)
    hdr = ["profile", "placement", "shards", "runs",
           *(f"{k}_{s}" for k in ("qps", *(f"{p}_ms" for p in c.PCT_NAMES), "touched_mean")
             for s in ("med", "min", "max"))]
    fig.tight_layout()
    return c.save(fig, out, "f5", cap) + [c.write_table(out, "f5", hdr, rows)]


def main(argv: list[str] | None = None) -> int:
    return c.run_main(__doc__, plot, "f5", argv)


if __name__ == "__main__":
    sys.exit(main())
