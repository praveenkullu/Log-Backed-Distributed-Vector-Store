"""Runbook statistics (M7): live set per step, peak live set, and the slots hnswlib needs.

    python eval/datasets/stats.py --runbook data/sift1m/runbook.jsonl

hnswlib's mark_deleted keeps a slot until the same id is inserted again, and the clustered
runbook never re-inserts a deleted id, so every inserted vector holds a slot to the end:
slots needed = peak live set + unreclaimed tombstones = total inserts. Size
VS_INDEX_MAX_ELEMENTS from "slots_needed", never from the final live count.
"""

from __future__ import annotations

import argparse
import json


def replay(path: str) -> dict:
    live: set[int] = set()
    ever: set[int] = set()
    inserts = deletes = searches = peak = tombstones = 0
    per_step = []
    for line in open(path):
        s = json.loads(line)
        ids = range(s["start"], s["end"]) if "start" in s else s.get("ids", [])
        if s["op"] == "insert":
            for i in ids:
                if i in ever and i not in live:
                    tombstones -= 1  # re-insert reuses its slot
                live.add(i)
                ever.add(i)
            inserts += len(ids)
        elif s["op"] == "delete":
            for i in ids:
                if i not in live:
                    raise ValueError(f"step {s['step']}: delete of id {i}, which is not live")
                live.discard(i)
            tombstones += len(ids)
            deletes += len(ids)
        else:
            searches += 1
        peak = max(peak, len(live))
        per_step.append({"step": s["step"], "op": s["op"], "n": len(ids), "live": len(live)})
    return {"steps": len(per_step), "search_steps": searches, "inserts": inserts, "deletes": deletes,
            "final_live": len(live), "peak_live": peak, "unreclaimed_tombstones": tombstones,
            "slots_needed": len(live) + tombstones, "per_step": per_step}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--runbook", required=True)
    ap.add_argument("--per-step", action="store_true", help="also print the live set per step")
    args = ap.parse_args()
    r = replay(args.runbook)
    if not args.per_step:
        r.pop("per_step")
    print(json.dumps(r, indent=2))


if __name__ == "__main__":
    main()
