"""F3: recovery time vs. index size, full replay vs. checkpoint + tail, with the crossover marked.

    python eval/plots/f3.py --results results --out paper/figures

Per run: catch-up time is the first recovery.jsonl record with caught_up, and time to target
recall the first with recall_target_met (t_us is relative to the restart). Panel (a) plots both
against index size per mode (median across runs, min–max bars) and marks where least-squares
lines through the catch-up times cross. Panel (b) is one run per mode at the largest size: its
progress over time, with the fault events from events.jsonl drawn on the same clock.
"""

from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from plots import common as c  # noqa: E402
from plots.common import Run, SchemaError  # noqa: E402

FIELDS = ["t_us", "mode", "index_size", "applied_offset", "target_offset", "recall_at_10", "caught_up",
          "recall_target_met"]
MODES = ("full_replay", "checkpoint_tail")
MODE_LABEL = {"full_replay": "full replay", "checkpoint_tail": "checkpoint + tail"}


def summary(r: Run) -> dict:
    rec = r.columns("recovery.jsonl", FIELDS)
    if rec["t_us"].size == 0:
        raise SchemaError(f"{r.id}: recovery.jsonl has no records")
    modes = set(rec["mode"].tolist())
    if len(modes) != 1:
        raise SchemaError(f"{r.id}: recovery.jsonl mixes modes {sorted(modes)}")

    def first(flag: str) -> float:
        hit = np.flatnonzero(rec[flag])
        return float(rec["t_us"][hit[0]]) / 1e6 if hit.size else float("nan")

    return {"mode": modes.pop(), "size": int(rec["index_size"][0]), "catch_up_s": first("caught_up"),
            "recall_s": first("recall_target_met")}


def restart_t0(r: Run) -> int | None:
    """Recovery's t_us origin is the restart that began it: the last restart event of the run."""
    if not r.has("events.jsonl"):
        return None
    restarts = [e["t_us"] for e in r.records("events.jsonl") if e["params"].get("action") == "restart"]
    return max(restarts) if restarts else None


def fit(xs: np.ndarray, ys: np.ndarray) -> tuple[float, float] | None:
    ok = ~np.isnan(ys)
    if np.unique(xs[ok]).size < 2:
        return None
    slope, icept = np.polyfit(xs[ok], ys[ok], 1)
    return float(slope), float(icept)


def crossover(fits: dict[str, tuple[float, float] | None]) -> float | None:
    a, b = fits.get("full_replay"), fits.get("checkpoint_tail")
    if not a or not b or a[0] == b[0]:
        return None
    x = (b[1] - a[1]) / (a[0] - b[0])
    return x if x > 0 else None


def plot(runs: list[Run], out: str) -> list[str]:
    multi = len({r.profile for r in runs}) > 1
    fig, (ax, ax_t) = c.plt.subplots(1, 2, figsize=(7.5, 3), gridspec_kw={"width_ratios": [1.2, 1]})
    rows, notes = [], []
    sums = {r.id: summary(r) for r in runs}
    for (profile,), prs in c.group(runs, lambda r: (r.profile,)).items():
        fits = {}
        max_size = 0
        for mode in MODES:
            mrs = [r for r in prs if sums[r.id]["mode"] == mode]
            if not mrs:
                continue
            color = c.MODE_COLOR[mode]
            sizes = np.array(sorted({sums[r.id]["size"] for r in mrs}))
            max_size = max(max_size, int(sizes.max()))
            for metric, marker, ls, what in (("catch_up_s", "o", "-", "caught up"),
                                             ("recall_s", "^", ":", "recall ≥ target")):
                pts = []
                for s in sizes:
                    at = [sums[r.id][metric] for r in mrs if sums[r.id]["size"] == s]
                    c.check_runs(len(at), f"F3 {mode} size {s}")
                    pts.append(c.spread(at))
                    rows.append([profile, mode, metric, int(s), len(at), *pts[-1]])
                med, err = c.errbar(pts)
                ok = ~np.isnan(med)
                lab = c.profile_label(mrs[0], multi, f"{MODE_LABEL[mode]}: {what}")
                ax.errorbar(sizes[ok], med[ok], yerr=err[:, ok], color=color, marker=marker, ls=ls, capsize=2,
                            label=lab, mfc="none" if metric == "recall_s" else color)
            xs = np.array([sums[r.id]["size"] for r in mrs], dtype=float)
            fits[mode] = fit(xs, np.array([sums[r.id]["catch_up_s"] for r in mrs]))
        x = crossover(fits)
        if x is None:
            notes.append(f"{c.PROFILE_NAME.get(profile, profile)}: no crossover of the catch-up fits")
            rows.append([profile, "crossover", "catch_up_s", "", "", float("nan"), float("nan"), float("nan")])
        else:
            y = fits["full_replay"][0] * x + fits["full_replay"][1]
            inside = x <= max_size
            ax.axvline(x, color=c.INK2, lw=0.8, ls="--")
            ax.annotate(f"crossover ≈ {x:,.0f} vectors" + ("" if inside else " (extrapolated)"),
                        (x, y), xytext=(6, 18), textcoords="offset points", fontsize=7, color=c.INK,
                        arrowprops={"arrowstyle": "-", "color": c.INK2, "lw": 0.6})
            notes.append(f"{c.PROFILE_NAME.get(profile, profile)}: least-squares catch-up lines cross at "
                         f"≈{x:,.0f} vectors{'' if inside else ', outside the measured range'}")
            rows.append([profile, "crossover", "catch_up_s", round(x), "", y, float("nan"), float("nan")])
    ax.set_xlabel("index size recovered (vectors)")
    ax.set_ylabel("time after restart (s)")
    ax.set_xlim(left=0)
    c.thousands(ax.xaxis)
    ax.set_ylim(bottom=0)
    ax.set_title("(a) recovery time vs. index size", loc="left")
    ax.legend(loc="upper left", fontsize=6)

    # (b) one trajectory per mode at its largest size, on the driver's clock, with the faults.
    for mode in MODES:
        mrs = [r for r in runs if sums[r.id]["mode"] == mode]
        if not mrs:
            continue
        r = max(mrs, key=lambda r: (sums[r.id]["size"], r.id))
        rec = r.columns("recovery.jsonl", FIELDS)
        t = rec["t_us"] / 1e6
        frac = rec["applied_offset"] / np.maximum(rec["target_offset"], 1)
        color = c.MODE_COLOR[mode]
        ax_t.plot(t, frac, color=color, label=f"{MODE_LABEL[mode]}: applied / target offset")
        ok = ~np.isnan(rec["recall_at_10"])
        ax_t.plot(t[ok], rec["recall_at_10"][ok], color=color, marker="^", mfc="none", ls="none",
                  label=f"{MODE_LABEL[mode]}: recall@10")
        t0 = restart_t0(r)
        if t0 is not None:  # the fault window on the same clock: first stop/kill until the restart
            downs = [e["t_us"] for e in r.records("events.jsonl") if e["kind"] == "kill"]
            if downs:
                ax_t.axvspan((min(downs) - t0) / 1e6, 0, color=color, alpha=0.08, lw=0)
                victim = next(e for e in r.records("events.jsonl") if e["t_us"] == min(downs))
                ax_t.text((min(downs) - t0) / 1e6, 0.5, f" {victim['params'].get('action', 'kill')} "
                          f"{victim['target']}", rotation=90, fontsize=6, color=c.INK2, va="center")
    ax_t.axvline(0, color=c.INK2, lw=0.8, ls="--")
    ax_t.text(0, 0.5, " restart", fontsize=6, color=c.INK2, rotation=90, va="center")
    ax_t.set_xlabel("time since restart (s)")
    ax_t.set_ylim(0, 1.05)
    ax_t.set_title("(b) progress at the largest size", loc="left")
    ax_t.legend(loc="upper center", bbox_to_anchor=(0.5, -0.2), ncols=2, fontsize=6)
    cap = c.caption(runs, "F3: replica recovery time after a restart, full log replay vs. checkpoint + tail replay",
                    "Catch-up: applied offset reaches the target; recall: the replica's own recall@10 over its "
                    "partitions reaches the target. Points: median across runs; bars: min–max. "
                    + "; ".join(notes) + ".")
    c.noop_mark(fig, runs)
    hdr = ["profile", "mode", "metric", "index_size", "runs", "median_s", "min_s", "max_s"]
    return c.save(fig, out, "f3", cap) + [c.write_table(out, "f3", hdr, rows)]


def main(argv: list[str] | None = None) -> int:
    return c.run_main(__doc__, plot, "f3", argv)


if __name__ == "__main__":
    sys.exit(main())
