"""manifest.json assembly and hardware introspection (M9)."""

from __future__ import annotations

import datetime
import hashlib
import os
import platform
import socket
import subprocess
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", ".."))


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _git(*args: str) -> str:
    try:
        return subprocess.run(["git", "-C", ROOT, *args], capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def git_state() -> tuple[str, bool]:
    """(full sha, dirty). In a container without .git, VS_GIT_SHA-free fallback is 'unknown'."""
    sha = _git("rev-parse", "HEAD") or os.environ.get("GIT_SHA", "unknown")
    dirty = bool(_git("status", "--porcelain", "--untracked-files=no")) if sha != "unknown" else False
    return sha, dirty


def run_id(figure: str, profile: str, sha: str, out_dir: str | None = None) -> str:
    """<figure>-<profile>-<UTC yyyymmddThhmmssZ>-<short sha>. The format has one-second
    resolution, so when out_dir already holds this id, wait for the next second."""
    while True:
        ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        rid = f"{figure}-{profile}-{ts}-{sha[:7]}".lower()
        if out_dir is None or not os.path.exists(os.path.join(out_dir, rid)):
            return rid
        time.sleep(0.05)


def _disk_type() -> str:
    try:
        dev = os.stat(ROOT).st_dev
        major, minor = os.major(dev), os.minor(dev)
        base = os.path.realpath(f"/sys/dev/block/{major}:{minor}")
        for p in (base, os.path.dirname(base)):
            rot = os.path.join(p, "queue", "rotational")
            if os.path.exists(rot):
                name = os.path.basename(p)
                if open(rot).read().strip() == "1":
                    return "hdd"
                return "nvme" if name.startswith("nvme") else "ssd"
    except OSError:
        pass
    return "unknown"


def _docker_version() -> str:
    try:
        out = subprocess.run(["docker", "version", "--format", "{{.Server.Version}}"], capture_output=True,
                             text=True, timeout=10)
        return out.stdout.strip() or "unavailable"
    except (OSError, subprocess.TimeoutExpired):
        return "unavailable"


def this_host(role: str) -> dict:
    ram = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    return {"hostname": socket.gethostname(), "role": role, "cores": os.cpu_count() or 0, "ram_bytes": ram,
            "disk_type": _disk_type(), "kernel": platform.release(), "docker_version": _docker_version()}


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def runbook_info(path: str) -> dict:
    return {"path": os.path.relpath(path, ROOT) if path.startswith(ROOT) else path,
            "sha256": sha256_file(path), "steps": sum(1 for _ in open(path))}
