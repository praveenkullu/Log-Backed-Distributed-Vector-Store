"""Fetch SIFT1M and write it in big-ann-benchmarks .fbin/.ibin form (M7).

    python eval/datasets/fetch.py --out data/sift1m

Idempotent: a file whose sha256 is already recorded in SHA256SUMS is not fetched again.
Produces base.fbin (1,000,000 x 128 float32), query.fbin (10,000 x 128) and SHA256SUMS.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile

import numpy as np

URL = "ftp://ftp.irisa.fr/local/texmex/corpus/sift.tar.gz"
OUTPUTS = ("base.fbin", "query.fbin")


def read_fvecs(path: str) -> np.ndarray:
    raw = np.fromfile(path, dtype="<i4")
    dim = raw[0]
    rows = raw.reshape(-1, dim + 1)
    if not (rows[:, 0] == dim).all():
        raise ValueError(f"{path}: inconsistent row dimensions")
    return rows[:, 1:].view("<f4").copy()


def write_fbin(path: str, x: np.ndarray) -> None:
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        np.array(x.shape, dtype="<u4").tofile(f)
        x.astype("<f4").tofile(f)
    os.replace(tmp, path)


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def recorded(out: str) -> dict[str, str]:
    p = os.path.join(out, "SHA256SUMS")
    if not os.path.exists(p):
        return {}
    sums = {}
    for line in open(p):
        digest, name = line.split()
        sums[name] = digest
    return sums


def complete(out: str) -> bool:
    sums = recorded(out)
    return all(n in sums and os.path.exists(os.path.join(out, n)) and sha256(os.path.join(out, n)) == sums[n]
               for n in OUTPUTS)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="data/sift1m")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    if complete(args.out):
        print(f"{args.out}: already complete, nothing fetched")
        return
    with tempfile.TemporaryDirectory(dir=args.out) as tmp:
        tgz = os.path.join(tmp, "sift.tar.gz")
        print(f"downloading {URL}", file=sys.stderr)
        subprocess.run(["curl", "-fSL", "--retry", "5", "-o", tgz, URL], check=True)
        with tarfile.open(tgz) as t:
            t.extractall(tmp, filter="data")
        src = os.path.join(tmp, "sift")
        write_fbin(os.path.join(args.out, "base.fbin"), read_fvecs(os.path.join(src, "sift_base.fvecs")))
        write_fbin(os.path.join(args.out, "query.fbin"), read_fvecs(os.path.join(src, "sift_query.fvecs")))
    with open(os.path.join(args.out, "SHA256SUMS"), "w") as f:
        for n in OUTPUTS:
            f.write(f"{sha256(os.path.join(args.out, n))}  {n}\n")
    print(open(os.path.join(args.out, "SHA256SUMS")).read(), end="")


if __name__ == "__main__":
    main()
