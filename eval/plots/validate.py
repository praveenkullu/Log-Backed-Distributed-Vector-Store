"""Checks results directories against docs/results-schema.md before anything is plotted.

    python eval/plots/validate.py results                   # every run under a results root
    python eval/plots/validate.py results/f1-single-...     # one run

Reports every invalid run (not just the first) and exits 1 if any is invalid, so reproduce.sh can
stop before a six-hour campaign turns into a figure. The checks are driverlib/writers.py's, the
one encoding of the schema.
"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from driverlib import writers  # noqa: E402


def run_dirs(path: str) -> list[str]:
    if os.path.exists(os.path.join(path, "manifest.json")):
        return [path]
    if not os.path.isdir(path):
        raise FileNotFoundError(f"{path}: not a directory")
    return sorted(os.path.join(path, d) for d in os.listdir(path) if os.path.isdir(os.path.join(path, d)))


def validate(paths: list[str]) -> list[tuple[str, str]]:
    """(run dir, problem) for every invalid run."""
    bad = []
    for p in paths:
        for d in run_dirs(p):
            try:
                writers.validate_run(d)
            except (writers.SchemaError, ValueError, OSError) as e:
                bad.append((d, str(e)))
    return bad


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("paths", nargs="+", help="results root(s) or run directories")
    args = ap.parse_args(argv)
    try:
        n = sum(len(run_dirs(p)) for p in args.paths)
        bad = validate(args.paths)
    except FileNotFoundError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    for d, err in bad:
        print(f"INVALID {d}: {err}", file=sys.stderr)
    print(f"{n - len(bad)}/{n} runs valid")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
