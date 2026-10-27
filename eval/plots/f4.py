"""F4: per-query recall@10 vs. fraction of shards reachable, hash vs. centroid placement.

    python eval/plots/f4.py --results results --out paper/figures

The distribution is the result (M11 brief rule 7): panel (a) is a violin of per-query recall
(latency.jsonl, ADR-006) pooled across runs, with each run's mean drawn on top and y = x for
reference; panel (b) is the share of queries that lost (nearly) all of their neighbourhood (recall < 0.1),
which a mean hides. Recall is against the full ground truth, so it includes what the lost shards held.
"""

from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from plots import common as c  # noqa: E402
from plots.common import Run, SchemaError  # noqa: E402

LOST = 0.1  # a query below this recall lost (nearly) its whole neighbourhood
MODES = ("hash", "centroid")


def per_query(r: Run) -> dict[float, np.ndarray]:
    """fraction reachable -> per-query recall (nulls dropped: empty ground truth)."""
    steps = r.columns("steps.jsonl", ["step", "op", "shards_reachable"])
    shards = r.manifest["topology"]["shards"]
    frac = {int(s): k / shards for s, op, k in zip(steps["step"], steps["op"], steps["shards_reachable"])
            if op == "search"}
    lat = r.columns("latency.jsonl", ["step"], optional=["recall_at_10"])  # absent = null (ADR-006)
    out: dict[float, list] = {}
    for s, rec in zip(lat["step"], lat["recall_at_10"]):
        if np.isnan(rec):
            continue
        if int(s) not in frac:
            raise SchemaError(f"{r.id}: latency.jsonl has queries for step {s}, which steps.jsonl has no search for")
        out.setdefault(frac[int(s)], []).append(rec)
    if not out:
        raise SchemaError(f"{r.id}: no per-query recall_at_10 in latency.jsonl (F4 needs ADR-006 per-query recall)")
    return {f: np.array(v) for f, v in out.items()}


def plot(runs: list[Run], out: str) -> list[str]:
    for r in runs:
        if r.manifest["topology"]["placement_mode"] not in MODES:
            raise SchemaError(f"{r.id}: placement_mode {r.manifest['topology']['placement_mode']!r}; F4 compares "
                              "hash and centroid")
    groups = c.group(runs, lambda r: (r.profile, MODES.index(r.manifest["topology"]["placement_mode"])))
    multi = len({r.profile for r in runs}) > 1
    fig, (ax, ax_l) = c.plt.subplots(1, 2, figsize=(7.5, 3), gridspec_kw={"width_ratios": [1.6, 1]})
    fracs = sorted({f for r in runs for f in per_query(r)})
    width = min(np.diff(fracs)) if len(fracs) > 1 else 0.25
    n_groups = len(groups)
    rows = []
    for gi, ((profile, mi), rs) in enumerate(groups.items()):
        mode = MODES[mi]
        color = c.PLACEMENT_COLOR[mode]
        lab = c.profile_label(rs[0], multi, mode)
        offset = (gi - (n_groups - 1) / 2) * width / (n_groups + 0.5)
        pq = [per_query(r) for r in rs]
        xs, lost, data = [], [], []
        for f in fracs:
            pooled = np.concatenate([p[f] for p in pq if f in p]) if any(f in p for p in pq) else np.array([])
            if pooled.size == 0:
                continue
            c.check_runs(sum(f in p for p in pq), f"F4 {lab} at {f:.2f}")
            means = [float(p[f].mean()) for p in pq if f in p]
            lost_runs = [float((p[f] < LOST).mean()) for p in pq if f in p]
            xs.append(f)
            data.append(pooled)
            lost.append(c.spread(lost_runs))
            ax.plot([f + offset] * len(means), means, ls="none", marker="_", ms=9, mew=1.5, color=c.INK)
            q = np.percentile(pooled, [10, 50, 90])
            rows.append([profile, mode, f, len(means), pooled.size, *c.spread(means), *q, *lost[-1]])
        if not data:
            continue
        vp = ax.violinplot(data, positions=[x + offset for x in xs], widths=width / (n_groups + 0.5) * 0.95,
                           showextrema=False, showmedians=True)
        for body in vp["bodies"]:
            body.set_facecolor(color)
            body.set_edgecolor(color)
            body.set_alpha(0.45)
        vp["cmedians"].set_color(color)
        ax.plot([], [], color=color, lw=6, alpha=0.45, label=f"{lab}: per-query recall")
        med, err = c.errbar(lost)
        ax_l.errorbar(xs, med, yerr=err, color=color, marker="o", capsize=2, label=lab)
    ax.plot([], [], ls="none", marker="_", ms=9, mew=1.5, color=c.INK, label="one run's mean")
    ax.plot([0, 1], [0, 1], color=c.MUTED, ls="--", lw=0.8, label="y = x")
    ax.set_xticks(fracs, [f"{f:.2f}" for f in fracs])
    ax.set_xlim(min(fracs) - width * 0.6, max(fracs) + width * 0.6)
    ax.set_ylim(-0.02, 1.02)
    ax.set_xlabel("fraction of shards reachable")
    ax.set_ylabel("recall@10 (full ground truth)")
    ax.set_title("(a) per-query recall distribution", loc="left")
    ax.legend(loc="upper left", fontsize=6)
    ax_l.set_xticks(fracs, [f"{f:.2f}" for f in fracs])
    ax_l.set_ylim(-0.02, 1.02)
    ax_l.set_xlabel("fraction of shards reachable")
    ax_l.set_ylabel(f"share of queries with recall < {LOST}")
    ax_l.set_title("(b) queries that lost their neighbourhood", loc="left")
    ax_l.legend(loc="upper right", fontsize=6)
    cap = c.caption(runs, "F4: recall@10 per query as shards become unreachable, hash vs. centroid placement",
                    "Violins pool every query across runs; bars mark each run's mean; (b) shows the median and "
                    "min–max across runs. Every replica of a lost shard was killed.")
    c.noop_mark(fig, runs)
    hdr = ["profile", "placement", "fraction_reachable", "runs", "queries", "mean_med", "mean_min", "mean_max",
           "p10", "p50", "p90", "lost_med", "lost_min", "lost_max"]
    return c.save(fig, out, "f4", cap) + [c.write_table(out, "f4", hdr, rows)]


def main(argv: list[str] | None = None) -> int:
    return c.run_main(__doc__, plot, "f4", argv)


if __name__ == "__main__":
    sys.exit(main())
