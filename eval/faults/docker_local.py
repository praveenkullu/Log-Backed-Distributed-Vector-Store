"""Profile S: the Compose stack on this host. docker kill / stop / start / pause.

Services are found by Compose labels (project + service), never by container name, since M6
sets no container_name. Pass `containers` to map service names to containers directly
(the backend's own tests use throwaway containers).

Compose gives every service `restart: on-failure`. Docker ignores the policy for a container
stopped by hand, but rather than depend on that, kill/stop first set the container's policy to
"no" and restart() puts the saved policy back, so a fault stays in place until we undo it.

Network faults go through netem.py inside the container's namespace; their events say
backend "netem".
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable

from .base import Event, FaultBackend, Runner, event
from .netem import TOOL_IMAGE, DockerNetns, Netem

log = logging.getLogger("faults")


class DockerLocal(FaultBackend):
    name = "docker_local"

    def __init__(self, project: str = "vectorstore", runner: Runner | None = None,
                 containers: dict[str, str] | None = None, sink: Callable[[Event], None] | None = None,
                 stop_timeout_s: int = 10, tool_image: str = TOOL_IMAGE) -> None:
        super().__init__(sink)
        self.project, self.runner, self.containers = project, runner or Runner(), containers
        self.stop_timeout_s = stop_timeout_s
        self.netem = Netem(DockerNetns(lambda s: self.runner, self.container, tool_image), self._emit)
        self.policies: dict[str, str] = {}  # service -> restart policy saved by kill/stop
        self.paused: set[str] = set()
        self._timers: dict[str, threading.Timer] = {}
        self._mu = threading.Lock()

    def docker(self, *args: str, check: bool = True) -> str:
        return self.runner.run(["docker", *args], check=check)

    def container(self, service: str) -> str:
        if self.containers is not None:
            return self.containers[service]
        ids = self.docker("ps", "-aq", "--filter", f"label=com.docker.compose.project={self.project}",
                          "--filter", f"label=com.docker.compose.service={service}").split()
        if len(ids) != 1:
            raise RuntimeError(f"service {service!r} in project {self.project!r}: {len(ids)} containers")
        return ids[0]

    def _hold_down(self, service: str, cid: str) -> None:
        if service not in self.policies:
            self.policies[service] = self.docker("inspect", "-f", "{{.HostConfig.RestartPolicy.Name}}", cid).strip() or "no"
        self.docker("update", "--restart", "no", cid)

    def kill(self, service: str) -> Event:
        cid = self.container(service)
        self._hold_down(service, cid)
        self.docker("kill", "--signal", "KILL", cid)
        return self._emit(event("kill", service, {"action": "kill", "signal": "SIGKILL"}, self.name))

    def stop(self, service: str) -> Event:
        cid = self.container(service)
        self._hold_down(service, cid)
        self.docker("stop", "-t", str(self.stop_timeout_s), cid)
        return self._emit(event("kill", service, {"action": "stop", "signal": "SIGTERM",
                                                  "grace_s": self.stop_timeout_s}, self.name))

    def restart(self, service: str) -> Event:
        cid = self.container(service)
        self._unpause(service)
        if not self._running(cid):
            self.docker("start", cid)
        policy = self.policies.pop(service, None)
        if policy:
            self.docker("update", "--restart", policy, cid)
        return self._emit(event("restart", service, {"action": "restart"}, self.name))

    def pause(self, service: str, seconds: float) -> Event:
        cid = self.container(service)
        self.docker("pause", cid)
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
        self.docker("unpause", self.container(service), check=False)

    def partition(self, a: str, b: str) -> Event:
        return self.netem.partition(a, b)

    def heal(self, a: str, b: str) -> Event:
        return self.netem.heal(a, b)

    def delay(self, service: str, ms: int, jitter_ms: int = 0) -> Event:
        return self.netem.delay(service, ms, jitter_ms)

    def clear_delay(self, service: str) -> Event:
        return self.netem.clear_delay(service)

    def _state(self, cid: str) -> tuple[bool, bool]:
        out = self.docker("inspect", "-f", "{{.State.Running}} {{.State.Paused}}", cid, check=False).split()
        return out[:1] == ["true"], out[1:2] == ["true"]

    def _running(self, cid: str) -> bool:
        return self._state(cid)[0]

    def is_up(self, service: str) -> bool:
        try:
            running, paused = self._state(self.container(service))
        except RuntimeError:
            return False
        return running and not paused

    def teardown(self) -> None:
        for s in sorted(self.paused):
            self._unpause(s)
        self.netem.teardown(self.is_up)
        for s in sorted(self.policies):
            try:
                self.restart(s)
            except RuntimeError as e:  # the container is gone: nothing left to undo
                log.warning("teardown: cannot restart %s: %s", s, e)
                self.policies.pop(s, None)
