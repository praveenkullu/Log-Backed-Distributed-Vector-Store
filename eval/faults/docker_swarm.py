"""Profiles L and C: the stack deployed with `docker stack deploy`, driven over SSH.

Service names translate to Swarm services `<stack>_<service>`; container-level actions (kill,
pause, netem) run over SSH on the node the service's running task is on.

Swarm restarts a killed task by itself (M6 deploys with restart_policy on-failure, default
delay 5 s), which would silently heal the fault and make F3's recovery look impossibly fast.
Handling, and what it means for F3:

- kill: SIGKILL the task's container on its node, then immediately scale the service to 0. The
  kill is genuinely ungraceful (no shutdown checkpoint); the scale lands inside the 5 s restart
  delay, so Swarm never starts a replacement on its own.
- stop: scale to 0 (Swarm sends SIGTERM and waits stop_grace_period, so a shard checkpoints).
- restart: scale back to 1. Swarm schedules a NEW task, which is a fresh container: recovery
  in F3 on L/C therefore includes container start. Profile L pins each replica to a node by
  label, so the new task lands where its checkpoint volume is (named volumes are node-local).

Every service in the stack runs exactly one replica (M6: one Swarm service per shard replica).
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable

from .base import Event, FaultBackend, Runner, SSHRunner, event
from .netem import TOOL_IMAGE, DockerNetns, Netem

log = logging.getLogger("faults")


class DockerSwarm(FaultBackend):
    name = "docker_swarm"

    def __init__(self, manager: Runner, stack: str = "vectorstore",
                 node_runner: Callable[[str], Runner] | None = None, sink: Callable[[Event], None] | None = None,
                 tool_image: str = TOOL_IMAGE) -> None:
        """manager runs docker on a Swarm manager; node_runner(node hostname) on a worker (by
        default SSH to the node's hostname, i.e. ~/.ssh/config or nodes.yaml names it)."""
        super().__init__(sink)
        self.manager, self.stack = manager, stack
        self.node_runner = node_runner or SSHRunner
        self.netem = Netem(DockerNetns(self._runner_for, self.container, tool_image), self._emit)
        self.scaled_down: set[str] = set()
        self.paused: set[str] = set()
        self._timers: dict[str, threading.Timer] = {}
        self._mu = threading.Lock()

    def svc(self, service: str) -> str:
        return f"{self.stack}_{service}"

    def node(self, service: str) -> str:
        out = self.manager.run(["docker", "service", "ps", self.svc(service), "--filter", "desired-state=running",
                                "--format", "{{.Node}}"]).split()
        if not out:
            raise RuntimeError(f"{self.svc(service)} has no running task")
        return out[0]

    def _runner_for(self, service: str) -> Runner:
        return self.node_runner(self.node(service))

    def container(self, service: str) -> str:
        ids = self._runner_for(service).run(
            ["docker", "ps", "-q", "--filter", f"label=com.docker.swarm.service.name={self.svc(service)}"]).split()
        if len(ids) != 1:
            raise RuntimeError(f"{self.svc(service)}: {len(ids)} containers on its node")
        return ids[0]

    def _scale(self, service: str, n: int, detach: bool) -> None:
        self.manager.run(["docker", "service", "scale", *(["-d"] if detach else []), f"{self.svc(service)}={n}"])

    def kill(self, service: str) -> Event:
        runner, cid = self._runner_for(service), self.container(service)
        runner.run(["docker", "kill", "--signal", "KILL", cid])
        self._scale(service, 0, detach=True)  # inside Swarm's restart delay: no replacement task
        self.scaled_down.add(service)
        return self._emit(event("kill", service, {"action": "kill", "signal": "SIGKILL", "swarm": "scaled_to_0"},
                                self.name))

    def stop(self, service: str) -> Event:
        self._scale(service, 0, detach=False)
        self.scaled_down.add(service)
        return self._emit(event("kill", service, {"action": "stop", "signal": "SIGTERM", "swarm": "scaled_to_0"},
                                self.name))

    def restart(self, service: str) -> Event:
        self._unpause(service)
        if service in self.scaled_down:
            self._scale(service, 1, detach=True)
            self.scaled_down.discard(service)
        return self._emit(event("restart", service, {"action": "restart", "swarm": "scaled_to_1"}, self.name))

    def pause(self, service: str, seconds: float) -> Event:
        runner, cid = self._runner_for(service), self.container(service)
        runner.run(["docker", "pause", cid])
        with self._mu:
            self.paused.add(service)
            t = self._timers[service] = threading.Timer(seconds, self._unpause, (service,))
            t.daemon = True
            t.start()
        return self._emit(event("pause", service, {"action": "pause", "seconds": seconds}, self.name))

    def _unpause(self, service: str) -> None:
        with self._mu:
            t = self._timers.pop(service, None)
            if t:
                t.cancel()
            if service not in self.paused:
                return
            self.paused.discard(service)
        try:
            self._runner_for(service).run(["docker", "unpause", self.container(service)], check=False)
        except RuntimeError as e:
            log.warning("unpause %s: %s", service, e)

    def partition(self, a: str, b: str) -> Event:
        return self.netem.partition(a, b)

    def heal(self, a: str, b: str) -> Event:
        return self.netem.heal(a, b)

    def delay(self, service: str, ms: int, jitter_ms: int = 0) -> Event:
        return self.netem.delay(service, ms, jitter_ms)

    def clear_delay(self, service: str) -> Event:
        return self.netem.clear_delay(service)

    def is_up(self, service: str) -> bool:
        if service in self.paused:
            return False
        out = self.manager.run(["docker", "service", "ps", self.svc(service), "--filter", "desired-state=running",
                                "--format", "{{.CurrentState}}"], check=False)
        return any(ln.startswith("Running") for ln in out.splitlines())

    def teardown(self) -> None:
        for s in sorted(self.paused):
            self._unpause(s)
        self.netem.teardown(self.is_up)
        for s in sorted(self.scaled_down):
            try:
                self.restart(s)
            except RuntimeError as e:
                log.warning("teardown: cannot restart %s: %s", s, e)
                self.scaled_down.discard(s)
