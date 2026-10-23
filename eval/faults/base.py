"""The fault-injection interface (M10). Frozen before any backend was written.

An experiment script holds a FaultBackend and never knows whether it is killing a container on
a laptop or a task on a Swarm node. Every method that changes the system returns an Event, the
record M9 appends to events.jsonl (docs/results-schema.md, ADR-007):

    {t_us, kind, target, params, backend}

t_us is the driver's monotonic clock (the same clock as every other *_us in results/) at the
moment the fault took effect, i.e. when the command returned. params always carries "action",
the method that emitted it, because stop/heal/clear_delay share a kind with kill/partition/delay.

Services are the M0 names, verbatim: redpanda, router, shard-{i}-r{j}, sidecar-{i}-r{j}, driver.
Backends translate them (container, Swarm task, VM).

Teardown is the backend's job, not the caller's: teardown() undoes everything this backend did
(heals partitions, clears delays, unpauses, brings killed services back, restores restart
policies) and is idempotent. Use the backend as a context manager so it runs in a finally:

    with DockerLocal() as f:
        sink(f.kill("shard-0-r1"))
        ...
"""

from __future__ import annotations

import shlex
import subprocess
import time
from abc import ABC, abstractmethod
from collections.abc import Callable

Event = dict  # {t_us: int, kind: str, target: str, params: dict, backend: str}

KINDS = ("kill", "restart", "pause", "partition", "delay", "move_partition", "note")
BACKENDS = ("docker_local", "docker_swarm", "netem", "noop")


def mono_us() -> int:
    """The driver clock (eval/driverlib/client.mono_us), without importing grpc."""
    return time.monotonic_ns() // 1000


def event(kind: str, target: str, params: dict, backend: str) -> Event:
    if kind not in KINDS:
        raise ValueError(f"event kind {kind!r} not in {KINDS}")
    if backend not in BACKENDS:
        raise ValueError(f"event backend {backend!r} not in {BACKENDS}")
    if "action" not in params:
        raise ValueError("event params must carry 'action' (ADR-007)")
    return {"t_us": mono_us(), "kind": kind, "target": target, "params": params, "backend": backend}


def pair(a: str, b: str) -> str:
    return f"{a}<->{b}"


class FaultBackend(ABC):
    """One way of breaking the system. See the module docstring for the contract."""

    name: str  # the events.jsonl backend value

    def __init__(self, sink: Callable[[Event], None] | None = None) -> None:
        self.sink = sink          # called with every event as it is emitted (e.g. RunWriter.write)
        self.events: list[Event] = []

    def _emit(self, ev: Event) -> Event:
        self.events.append(ev)
        if self.sink:
            self.sink(ev)
        return ev

    @abstractmethod
    def kill(self, service: str) -> Event:
        """Ungraceful: SIGKILL. The service stays down (no orchestrator restart) until restart()."""

    @abstractmethod
    def stop(self, service: str) -> Event:
        """Graceful: SIGTERM and the service's grace period (a shard writes a shutdown checkpoint)."""

    @abstractmethod
    def restart(self, service: str) -> Event:
        """Starts a killed, stopped or paused service. Returns when the start was issued; use
        wait_until_up for readiness."""

    @abstractmethod
    def pause(self, service: str, seconds: float) -> Event:
        """Freezes the service (SIGSTOP) and unpauses it after `seconds`, without blocking."""

    @abstractmethod
    def partition(self, a: str, b: str) -> Event:
        """Bidirectional network split between two services."""

    @abstractmethod
    def heal(self, a: str, b: str) -> Event:
        """Undoes partition(a, b)."""

    @abstractmethod
    def delay(self, service: str, ms: int, jitter_ms: int = 0) -> Event:
        """Adds latency to everything the service sends."""

    @abstractmethod
    def clear_delay(self, service: str) -> Event:
        """Undoes delay(service)."""

    @abstractmethod
    def is_up(self, service: str) -> bool:
        """Running and not paused. Says nothing about whether it is ready to serve."""

    def wait_until_up(self, service: str, timeout_s: float, poll_s: float = 0.2) -> bool:
        deadline = time.monotonic() + timeout_s
        while True:
            if self.is_up(service):
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(poll_s)

    def note(self, text: str, target: str = "") -> Event:
        """A fault the harness did not cause, e.g. a cable pulled by hand on Profile L."""
        return self._emit(event("note", target, {"action": "note", "text": text}, self.name))

    @abstractmethod
    def teardown(self) -> None:
        """Undoes everything this backend did. Idempotent; must not raise on a dead service."""

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        self.teardown()


class Runner:
    """Runs a command on one host. The seam the backend tests replace with a recording fake."""

    def run(self, argv: list[str], check: bool = True) -> str:
        p = subprocess.run(self.wrap(argv), capture_output=True, text=True)
        if check and p.returncode != 0:
            raise RuntimeError(f"{shlex.join(argv)}: exit {p.returncode}: {p.stderr.strip()}")
        return p.stdout

    def wrap(self, argv: list[str]) -> list[str]:
        return argv


class SSHRunner(Runner):
    """The same command on another host, over SSH with key auth (Profiles L and C)."""

    def __init__(self, host: str, options: tuple[str, ...] = ("-o", "BatchMode=yes")) -> None:
        self.host, self.options = host, options

    def wrap(self, argv: list[str]) -> list[str]:
        return ["ssh", *self.options, self.host, "--", shlex.join(argv)]
