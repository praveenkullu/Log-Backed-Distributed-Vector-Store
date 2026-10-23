"""Records intent, touches nothing: for testing the harness without Docker.

It keeps the up/down state a real backend would have, so is_up and wait_until_up behave. An
optional `effect(action, target)` hook lets a test make the fault real in a fake system, e.g.
mark a FakeCluster shard down on kill.
"""

from __future__ import annotations

import threading
from collections.abc import Callable

from .base import Event, FaultBackend, event, pair


class Noop(FaultBackend):
    name = "noop"

    def __init__(self, sink: Callable[[Event], None] | None = None,
                 effect: Callable[[str, str], None] | None = None) -> None:
        super().__init__(sink)
        self.effect = effect
        self.down: set[str] = set()
        self.paused: set[str] = set()
        self.partitions: set[tuple[str, str]] = set()
        self.delayed: set[str] = set()
        self._timers: dict[str, threading.Timer] = {}
        self._mu = threading.Lock()

    def _do(self, kind: str, action: str, target: str, **params) -> Event:
        if self.effect:
            self.effect(action, target)
        return self._emit(event(kind, target, {"action": action, **params}, self.name))

    def kill(self, service: str) -> Event:
        self.down.add(service)
        return self._do("kill", "kill", service, signal="SIGKILL")

    def stop(self, service: str) -> Event:
        self.down.add(service)
        return self._do("kill", "stop", service, signal="SIGTERM")

    def restart(self, service: str) -> Event:
        self._unpause(service)
        self.down.discard(service)
        return self._do("restart", "restart", service)

    def pause(self, service: str, seconds: float) -> Event:
        with self._mu:
            self.paused.add(service)
            t = self._timers[service] = threading.Timer(seconds, self._unpause, (service,))
            t.daemon = True
            t.start()
        return self._do("pause", "pause", service, seconds=seconds)

    def _unpause(self, service: str) -> None:
        with self._mu:
            t = self._timers.pop(service, None)
            if t:
                t.cancel()
            was = service in self.paused
            self.paused.discard(service)
        if was and self.effect:
            self.effect("unpause", service)

    def partition(self, a: str, b: str) -> Event:
        self.partitions.add((a, b))
        return self._do("partition", "partition", pair(a, b))

    def heal(self, a: str, b: str) -> Event:
        self.partitions.discard((a, b))
        return self._do("partition", "heal", pair(a, b))

    def delay(self, service: str, ms: int, jitter_ms: int = 0) -> Event:
        self.delayed.add(service)
        return self._do("delay", "delay", service, ms=ms, jitter_ms=jitter_ms)

    def clear_delay(self, service: str) -> Event:
        self.delayed.discard(service)
        return self._do("delay", "clear_delay", service)

    def is_up(self, service: str) -> bool:
        return service not in self.down and service not in self.paused

    def teardown(self) -> None:
        for a, b in sorted(self.partitions):
            self.heal(a, b)
        for s in sorted(self.delayed):
            self.clear_delay(s)
        for s in sorted(self.paused):
            self._unpause(s)
        for s in sorted(self.down):
            self.restart(s)
