"""F1: recall@10 and query latency over runbook steps: system vs. periodic rebuild vs. single-node hnswlib.

    python eval/plots/f1.py --results results --out paper/figures

Lines are the median across runs with the min–max band. Latency percentiles come from raw
latency.jsonl samples, per step for panel (b) and over the whole run for f1.csv.
"""

from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from plots import common as c  # noqa: E402
from plots.common import Run  # noqa: E402

REBUILD_COLORS = (c.ORANGE, c.YELLOW, c.MAGENTA, c.RED)


def series_key(r: Run) -> tuple:
    rebuild = int(r.manifest["config"].get("rebuild_interval_steps", 0)) if r.system == "baseline_rebuild" else 0
    order = {"system": 0, "baseline_single_node": 1, "baseline_rebuild": 2}[r.system]
    return r.profile, order, rebuild


def label(key: tuple, runs: list[Run], multi: bool) -> str:
    r = runs[0]
    name = {"system": f"system ({r.manifest['topology']['placement_mode']})",
            "baseline_single_node": "single-node hnswlib",
            "baseline_rebuild": f"rebuild every {key[2]} steps"}[r.system]
    return c.profile_label(r, multi, name)


def step_matrix(runs: list[Run], metric) -> tuple[np.ndarray, np.ndarray]:
    """steps × runs matrix of a per-step value (NaN where a run has none)."""
    per_run = [metric(r) for r in runs]
    steps = np.unique(np.concatenate([s for s, _ in per_run])) if per_run else np.array([])
    m = np.full((steps.size, len(runs)), np.nan)
    for j, (s, v) in enumerate(per_run):
        m[np.searchsorted(steps, s), j] = v
    return steps, m


def recall_by_step(r: Run) -> tuple[np.ndarray, np.ndarray]:
    cols = r.columns("steps.jsonl", ["step", "op", "n", "recall_at_10"])
    keep = (cols["op"] == "search") & (cols["n"] > 0) & ~np.isnan(cols["recall_at_10"])
    return cols["step"][keep], cols["recall_at_10"][keep]


def latency(r: Run) -> dict[str, np.ndarray]:
    return r.columns("latency.jsonl", ["step", "latency_us"])


def p99_by_step(r: Run) -> tuple[np.ndarray, np.ndarray]:
    lat = latency(r)
    order = np.argsort(lat["step"], kind="stable")
    steps, starts = np.unique(lat["step"][order], return_index=True)
    groups = np.split(lat["latency_us"][order].astype(float), starts[1:])
    return steps, np.array([np.percentile(g, 99) / 1000 for g in groups])


def band(ax, x, m, color, lab, step_plot: bool = False) -> None:
    med = np.nanmedian(m, axis=1)
    ax.plot(x, med, color=color, label=lab, lw=1.2, drawstyle="steps-post" if step_plot else "default")
    if m.shape[1] > 1:
        ax.fill_between(x, np.nanmin(m, axis=1), np.nanmax(m, axis=1), color=color, alpha=0.2, lw=0)


def plot(runs: list[Run], out: str) -> list[str]:
    groups = c.group(runs, series_key)
    multi = len({r.profile for r in runs}) > 1
    fig, (ax_r, ax_l) = c.plt.subplots(2, 1, figsize=(6.5, 5), sharex=True)
    rows, rebuild_i, counts = [], 0, []
    for key, rs in groups.items():
        if rs[0].system == "system":
            color = c.BLUE
        elif rs[0].system == "baseline_single_node":
            color = c.INK2
        else:
            color = REBUILD_COLORS[rebuild_i % len(REBUILD_COLORS)]
            rebuild_i += 1
        lab = label(key, rs, multi)
        c.check_runs(len(rs), f"F1 {lab}")
        counts.append(f"{lab}: {len(rs)}")
        x, m = step_matrix(rs, recall_by_step)
        band(ax_r, x, m, color, lab)
        x, m = step_matrix(rs, p99_by_step)
        band(ax_l, x, m, color, lab)

        pct = [c.percentiles(latency(r)["latency_us"] / 1000) for r in rs]
        rec = [recall_by_step(r)[1] for r in rs]
        rows.append([lab, rs[0].profile, len(rs),
                     *c.spread(float(np.mean(v)) if v.size else np.nan for v in rec),
                     *c.spread(float(np.min(v)) if v.size else np.nan for v in rec),
                     *(x for name in c.PCT_NAMES for x in c.spread(p[name] for p in pct))])

    ax_r.set_ylabel("recall@10")
    ax_r.set_ylim(top=1.01)
    ax_r.set_title("(a) recall@10 per search step (median across runs, band = min–max)", loc="left")
    ax_l.set_yscale("log")
    ax_l.set_ylim(bottom=0.05)  # a rebuild baseline searches an empty index until its first rebuild
    ax_l.set_ylabel("per-step p99 latency (ms)")
    ax_l.set_xlabel("runbook step")
    ax_l.set_title("(b) p99 query latency per search step, from raw samples", loc="left")
    cap = c.caption(runs, "F1: recall@10 and p99 query latency over the streaming runbook; system vs. "
                          "periodic rebuild vs. single-node hnswlib",
                    "Runs per series: " + "; ".join(counts) + ". Latency is measured at the driver; "
                    "baselines run in-process, so their latency excludes RPC and is not comparable "
                    "with the system's.")
    handles, labels = ax_r.get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncols=min(len(labels), 3), bbox_to_anchor=(0.5, -0.06))
    c.noop_mark(fig, runs)
    hdr = ["series", "profile", "runs",
           "recall_mean_med", "recall_mean_min", "recall_mean_max",
           "recall_min_med", "recall_min_min", "recall_min_max",
           *(f"{n}_ms_{s}" for n in c.PCT_NAMES for s in ("med", "min", "max"))]
    return c.save(fig, out, "f1", cap) + [c.write_table(out, "f1", hdr, rows)]


def main(argv: list[str] | None = None) -> int:
    return c.run_main(__doc__, plot, "f1", argv)


if __name__ == "__main__":
    sys.exit(main())
