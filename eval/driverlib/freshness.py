"""F2 retrievability probes (M9's most interesting code).

A probe writes one vector, records the log offset and the driver's clock, then polls two things
at once until both are seen or it gives up:

    inclusion       some replica's applied offset for the probe's partition passes write_offset
    retrievable     a search with the probe's own vector returns the probe's id in its top-k

Background inserts run at a fixed rate on a separate producer while probes are in flight; the
probe and background ids never overlap. Timed-out probes are written with timed_out = true and
null lags, never dropped: dropping them biases the lag distribution low (the flattering way).
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass

import numpy as np

from .client import mono_us
from .recall import K
from .runner import Target
from .writers import RunWriter

log = logging.getLogger("driver")


@dataclass
class ProbePlan:
    insert_rates: list[float]   # background vectors/s; one segment of probes per rate
    probes_per_rate: int
    timeout_s: float
    gap_s: float                # pause between probes
    poll_s: float               # pause between polls; 0 polls back to back
    tail_buffer: bool


class Inserter(threading.Thread):
    """Inserts ids [next_id, stop_id) at `rate` vectors/s in 100 ms ticks, until stopped."""

    TICK_S = 0.1

    def __init__(self, producer, namespace: str, next_id: int, stop_id: int, rate: float) -> None:
        super().__init__(daemon=True)
        self.producer, self.namespace, self.next_id, self.stop_id, self.rate = producer, namespace, next_id, stop_id, rate
        self.done = threading.Event()
        self.count = 0
        self.error: BaseException | None = None
        self.started_at = time.monotonic()

    def run(self) -> None:
        owed, tick = 0.0, time.monotonic()
        try:
            while not self.done.is_set():
                owed += self.rate * self.TICK_S
                n = min(int(owed), self.stop_id - self.next_id)
                if n > 0:
                    self.producer.send({"op": "insert", "ns": self.namespace,
                                        "start": self.next_id, "end": self.next_id + n})
                    self.next_id += n
                    self.count += n
                    owed -= n
                if self.next_id >= self.stop_id:
                    log.warning("background inserter ran out of ids at %d", self.next_id)
                    return
                tick += self.TICK_S
                self.done.wait(max(0.0, tick - time.monotonic()))
        except BaseException as e:  # surfaced by stop(): a dead inserter must not pass silently
            self.error = e

    def achieved(self) -> float:
        return self.count / max(1e-9, time.monotonic() - self.started_at)

    def stop(self) -> None:
        self.done.set()
        self.join()
        if self.error:
            raise RuntimeError("background inserter failed") from self.error


def probe(t: Target, vec: np.ndarray, id_: int, timeout_s: float, poll_s: float) -> dict:
    """One probe. Returns the timing fields of a freshness.jsonl record."""
    t_write = mono_us()
    rep = t.producer.send({"op": "insert", "ns": t.namespace, "ids": [id_]})
    part, off = int(rep["partition"]), int(rep["offset"])
    deadline = t_write + int(timeout_s * 1e6)
    seen: dict[str, int] = {}

    def included() -> None:
        while mono_us() < deadline:
            if t.offsets.applied_past(part, off):  # applied is the NEXT offset
                seen["inclusion"] = mono_us()
                return
            time.sleep(poll_s)

    def retrievable() -> None:
        while mono_us() < deadline:
            r = t.router.search(t.namespace, vec, K, ef_search=t.ef_search)
            if id_ in r.ids:
                seen["retrievable"] = mono_us()
                return
            time.sleep(poll_s)

    threads = [threading.Thread(target=f, daemon=True) for f in (included, retrievable)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    t_inc, t_ret = seen.get("inclusion"), seen.get("retrievable")
    timed_out = t_inc is None or t_ret is None
    return {"write_offset": off, "t_write_us": t_write, "t_inclusion_us": t_inc, "t_retrievable_us": t_ret,
            "inclusion_lag_us": None if timed_out else t_inc - t_write,
            "retrievability_lag_us": None if timed_out else t_ret - t_write, "timed_out": timed_out}


def run_freshness(t: Target, background, w: RunWriter, *, base: np.ndarray, preloaded: int, plan: ProbePlan) -> dict:
    """Probes for each background insert rate in turn. Probe ids count down from the end of
    base; background ids count up from `preloaded`. Returns a summary for the log."""
    total = plan.probes_per_rate * len(plan.insert_rates)
    probe_ids = iter(range(len(base) - 1, len(base) - 1 - total, -1))
    next_bg, live, idx, timeouts = preloaded, preloaded, 0, 0
    for rate in plan.insert_rates:
        bg = Inserter(background, t.namespace, next_bg, len(base) - total, rate) if rate > 0 else None
        if bg:
            bg.start()
        try:
            for _ in range(plan.probes_per_rate):
                if bg and not bg.is_alive() and bg.error is None:
                    # Probes after this would carry insert_rate = rate with no background load.
                    raise RuntimeError(f"background inserter ran out of ids at {bg.next_id} during the "
                                       f"{rate:g}/s segment: lower --preload, the rates or --probes")
                id_ = next(probe_ids)
                graph = live + (bg.count if bg else 0)
                rec = probe(t, base[id_], id_, plan.timeout_s, plan.poll_s)
                timeouts += rec["timed_out"]
                w.write("freshness.jsonl", {"probe_idx": idx, **rec, "insert_rate": float(rate),
                                            "graph_size": graph, "tail_buffer": plan.tail_buffer})
                idx += 1
                live += 1
                time.sleep(plan.gap_s)
        finally:
            if bg:
                bg.stop()
        if bg:
            next_bg, live = bg.next_id, live + bg.count
            if bg.achieved() < 0.9 * rate:
                log.warning("background rate %.0f/s achieved only %.0f/s", rate, bg.achieved())
    return {"probes": idx, "timed_out": timeouts, "live": live}
