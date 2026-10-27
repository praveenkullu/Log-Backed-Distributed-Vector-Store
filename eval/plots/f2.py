"""F2: retrievability lag vs. insert rate and graph size, with inclusion lag alongside.

    python eval/plots/f2.py --results results --out paper/figures

Each point is the median across runs of a per-run percentile; bars are the min–max across runs.
Timed-out probes are never dropped: a percentile is taken with them as +inf (right-censored), so
a percentile that lands on a timed-out probe is drawn as an open triangle at the top of the
axis, and every panel prints how many probes timed out.
"""

from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from plots import common as c  # noqa: E402
from plots.common import Run  # noqa: E402

FIELDS = ["insert_rate", "graph_size", "timed_out", "inclusion_lag_us", "retrievability_lag_us"]
SIZE_BINS = 4


def probes(r: Run) -> dict[str, np.ndarray]:
    p = dict(r.columns("freshness.jsonl", FIELDS))  # a copy: the cached columns stay raw
    for f in ("inclusion_lag_us", "retrievability_lag_us"):
        lag = p[f].astype(float) / 1000  # ms
        lag[p["timed_out"]] = np.inf  # censored, not missing
        p[f] = lag
    return p


def censored_pct(lags: np.ndarray, q: float) -> float:
    """Percentile with timed-out probes as +inf; inf when it lands on one; NaN when no probes."""
    if lags.size == 0:
        return float("nan")
    s = np.sort(lags)
    return float(s[min(s.size - 1, int(np.ceil(q / 100 * s.size)) - 1 if q > 0 else 0)])


def size_bins(lags_runs: list[dict[str, np.ndarray]]) -> np.ndarray:
    sizes = np.concatenate([p["graph_size"] for p in lags_runs]).astype(float)
    if sizes.size == 0 or sizes.max() <= sizes.min():
        return np.array([sizes.min(), sizes.min() + 1]) if sizes.size else np.array([0.0, 1.0])
    return np.unique(np.quantile(sizes, np.linspace(0, 1, SIZE_BINS + 1)))


def binned(runs: list[Run], key: str, edges: np.ndarray | None, metric: str, q: float,
           where: float | None = None) -> tuple[np.ndarray, list[list[float]]]:
    """x values and, per x, one censored percentile per run. edges=None: x is each distinct value
    of `key`; otherwise quantile bins of it. `where` keeps only probes at that insert rate."""
    ps = [probes(r) for r in runs]
    if where is not None:
        ps = [{k: v[p["insert_rate"] == where] for k, v in p.items()} for p in ps]
    if edges is None:
        xs = np.unique(np.concatenate([p[key] for p in ps]))
    else:
        xs = (edges[:-1] + edges[1:]) / 2
    pts = []
    for i, x in enumerate(xs):
        per_run = []
        for p in ps:
            if edges is None:
                sel = p[key] == x
            else:
                hi = p[key] <= edges[i + 1] if i == len(xs) - 1 else p[key] < edges[i + 1]
                sel = (p[key] >= edges[i]) & hi
            per_run.append(censored_pct(p[metric][sel], q))
        pts.append(per_run)
    return xs, pts


def draw(ax, xs, pts, color, label, marker, ls="-", censor_y=1.0) -> list[list]:
    """Median and min–max of the finite values; a censored median is an open triangle at the top."""
    rows, fx, finite = [], [], []
    for x, per_run in zip(xs, pts):
        v = np.array(per_run, dtype=float)
        v = v[~np.isnan(v)]
        if v.size == 0:
            continue
        med = float(np.median(v))
        rows.append([label, float(x), med, float(v.min()), float(v.max()), int(np.isinf(v).sum())])
        if np.isfinite(med):
            fv = v[np.isfinite(v)]
            fx.append(x)
            finite.append((med, float(fv.min()), float(fv.max())))
        else:
            ax.plot([x], [censor_y], marker="^", mfc="none", color=color, ms=7, ls="none", clip_on=False,
                    transform=ax.get_xaxis_transform())
    if finite:
        med, err = c.errbar(finite)
        ax.errorbar(fx, med, yerr=err, color=color, marker=marker, ls=ls, capsize=2, label=label)
    return rows


RATE_COLORS = ("#9ec5f0", "#5c9ee6", c.BLUE, "#1a4f91", "#0d2b52")  # one hue, light to dark


def plot(runs: list[Run], out: str) -> list[str]:
    rows: list[list] = []
    groups = c.group(runs, lambda r: (r.profile,))
    multi = len(groups) > 1
    fig, axes = c.plt.subplots(1, 2, figsize=(7, 3), sharey=True)
    for (profile,), rs in groups.items():
        c.check_runs(len(rs), f"F2 {profile}")
        for metric, q, color, marker, ls, name, cy in (
                ("retrievability_lag_us", 50, c.BLUE, "o", "-", "retrievability p50", 1.0),
                ("retrievability_lag_us", 99, c.BLUE, "s", "--", "retrievability p99", 1.0),
                ("inclusion_lag_us", 50, c.ORANGE, "o", "-", "inclusion p50", 0.94),
                ("inclusion_lag_us", 99, c.ORANGE, "s", "--", "inclusion p99", 0.94)):
            xs, pts = binned(rs, "insert_rate", None, metric, q)
            for row in draw(axes[0], xs, pts, color, c.profile_label(rs[0], multi, name), marker, ls, cy):
                rows.append([profile, "insert_rate", "all", *row])
        # (b) graph size at a fixed insert rate, so the two variables are not confounded.
        edges = size_bins([probes(r) for r in rs])
        rates = np.unique(np.concatenate([probes(r)["insert_rate"] for r in rs]))
        for i, rate in enumerate(rates):
            col = RATE_COLORS[min(i, len(RATE_COLORS) - 1)] if len(rates) > 1 else c.BLUE
            name = c.profile_label(rs[0], multi, f"retrievability p50 @ {rate:g}/s")
            xs, pts = binned(rs, "graph_size", edges, "retrievability_lag_us", 50, where=rate)
            for row in draw(axes[1], xs, pts, col, name, "o"):
                rows.append([profile, "graph_size", f"{rate:g}", *row])
        xs, pts = binned(rs, "graph_size", edges, "inclusion_lag_us", 50)
        for row in draw(axes[1], xs, pts, c.ORANGE, c.profile_label(rs[0], multi, "inclusion p50 (all rates)"),
                        "o", "-", 0.94):
            rows.append([profile, "graph_size", "all", *row])
    n_to = sum(int(probes(r)["timed_out"].sum()) for r in runs)
    n_all = sum(probes(r)["timed_out"].size for r in runs)
    axes[0].set_xlabel("background insert rate (vectors/s)")
    axes[1].set_xlabel("graph size at probe (live vectors, quantile bins)")
    axes[0].set_ylabel("lag after write (ms)")
    for ax, t in zip(axes, ("(a) p50/p99 vs. insert rate", "(b) p50 vs. graph size, per insert rate")):
        ax.set_yscale("log")
        ax.set_title(t, loc="left")
        ax.legend(loc="best", fontsize=6)
    axes[0].text(0.0, -0.3, f"Timed-out probes: {n_to} of {n_all}; ▵ = percentile is censored (lands on a "
                 "timed-out probe).", transform=axes[0].transAxes, fontsize=6, color=c.INK2)
    cap = c.caption(runs, "F2: retrievability lag (write until the vector is returned by a search) and inclusion "
                          "lag (write until the shard's applied offset passes it)",
                    f"Points: median across runs of each run's percentile; bars: min–max. {n_to} of {n_all} "
                    "probes timed out and are kept as censored values, not dropped. All times are from the "
                    "driver's clock.")
    c.noop_mark(fig, runs)
    hdr = ["profile", "x_var", "insert_rate", "series", "x", "median_ms", "min_ms", "max_ms", "censored_runs"]
    return c.save(fig, out, "f2", cap) + [c.write_table(out, "f2", hdr, rows)]


def main(argv: list[str] | None = None) -> int:
    return c.run_main(__doc__, plot, "f2", argv)


if __name__ == "__main__":
    sys.exit(main())
