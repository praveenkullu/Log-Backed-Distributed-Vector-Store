"""Draws every figure that has runs: validate, then F1–F5, into paper/figures/.

    python eval/plots/all.py --results results --out paper/figures [--profile single]

A figure with no finished runs is skipped with a note, not an error; any other problem fails.
F6 (partition move) was cut in PROJECT_PLAN §6a, so there is no f6.py.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from plots import common as c  # noqa: E402
from plots import f1, f2, f3, f4, f5, validate  # noqa: E402

FIGURES = {"f1": f1, "f2": f2, "f3": f3, "f4": f4, "f5": f5}


def main(argv: list[str] | None = None) -> int:
    ap = c.parser(__doc__)
    ap.add_argument("--skip-validate", action="store_true", help="skip the full schema check (slow on F1 runs)")
    args = ap.parse_args(argv)
    if not args.skip_validate and validate.main(args.results) != 0:
        return 1
    c.style()
    status = 0
    for name, mod in FIGURES.items():
        try:
            runs = c.load_runs(args.results, name, args.profile, args.include_partial)
            if not runs:
                print(f"{name}: no finished runs, skipped")
                continue
            for p in mod.plot(runs, args.out):
                print(p)
        except c.SchemaError as e:
            print(f"error: {name}: {e}", file=sys.stderr)
            status = 2
    return status


if __name__ == "__main__":
    sys.exit(main())
