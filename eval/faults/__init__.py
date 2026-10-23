"""Fault injection (M10): one interface (base.FaultBackend), one backend per profile."""

from __future__ import annotations

from collections.abc import Callable

from .base import BACKENDS, KINDS, Event, FaultBackend, Runner, SSHRunner, event

__all__ = ["BACKENDS", "KINDS", "Event", "FaultBackend", "Runner", "SSHRunner", "event", "make"]


def make(name: str, sink: Callable[[Event], None] | None = None, **kw) -> FaultBackend:
    """noop | docker_local | docker_swarm (kw: manager=<ssh host>, stack=...)."""
    if name == "noop":
        from .noop import Noop
        return Noop(sink, **kw)
    if name == "docker_local":
        from .docker_local import DockerLocal
        return DockerLocal(sink=sink, **kw)
    if name == "docker_swarm":
        from .docker_swarm import DockerSwarm
        manager = kw.pop("manager")
        return DockerSwarm(SSHRunner(manager) if isinstance(manager, str) else manager, sink=sink, **kw)
    raise ValueError(f"unknown fault backend {name!r}")
