"""Network faults: tc netem delay and iptables partitions, inside a container's network namespace.

The commands run in a short-lived tool container that joins the target's namespace
(`docker run --net container:<id> --cap-add NET_ADMIN`), so the system's own containers need no
NET_ADMIN and no tc/iptables binaries, and the same code works on a Swarm node over SSH.

- delay: `tc qdisc replace dev eth0 root netem delay <ms>ms [<jitter>ms]` on the service's
  egress. Every reply it sends is late by ms, so a request's round trip grows by ms.
- partition(a, b): DROP both directions in both namespaces, in a chain of our own (VS_FAULT)
  hooked into INPUT and OUTPUT, so teardown can remove every rule without knowing which exist.

A leaked rule silently poisons every later run on that host, so teardown() clears every
namespace this object touched, whatever state it thinks it is in, and leaks() is what the test
asserts on. A namespace that died with its container took its rules with it.
"""

from __future__ import annotations

import shlex
from collections.abc import Callable

from .base import Event, Runner, event, pair

TOOL_IMAGE = "nicolaka/netshoot:v0.13"  # tc + iptables; pinned
CHAIN = "VS_FAULT"
DEV = "eth0"


class DockerNetns:
    """Runs a shell script in a container's network namespace via a tool container.

    runner_for(service) gives the host the container lives on; container_of(service) its id."""

    def __init__(self, runner_for: Callable[[str], Runner], container_of: Callable[[str], str],
                 tool_image: str = TOOL_IMAGE) -> None:
        self.runner_for, self.container_of, self.tool_image = runner_for, container_of, tool_image

    def sh(self, service: str, script: str, check: bool = True) -> str:
        cid = self.container_of(service)
        return self.runner_for(service).run(
            ["docker", "run", "--rm", "--net", f"container:{cid}", "--cap-add", "NET_ADMIN", "--cap-add", "NET_RAW",
             self.tool_image, "sh", "-c", script], check=check)

    def ips(self, service: str) -> list[str]:
        out = self.runner_for(service).run(
            ["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}",
             self.container_of(service)])
        ips = out.split()
        if not ips:
            raise RuntimeError(f"{service} has no IP address (is it running?)")
        return ips


class Netem:
    name = "netem"

    def __init__(self, ns: DockerNetns, emit: Callable[[Event], Event]) -> None:
        self.ns, self.emit = ns, emit
        self.touched: set[str] = set()    # every namespace we ever changed: teardown clears them all
        self.delayed: set[str] = set()
        self.partitions: dict[tuple[str, str], tuple[list[str], list[str]]] = {}

    def delay(self, service: str, ms: int, jitter_ms: int = 0) -> Event:
        if ms <= 0 or jitter_ms < 0:
            raise ValueError("delay needs ms > 0 and jitter_ms >= 0")
        self.touched.add(service)
        spec = f"delay {int(ms)}ms" + (f" {int(jitter_ms)}ms" if jitter_ms else "")
        self.ns.sh(service, f"tc qdisc replace dev {DEV} root netem {spec}")
        self.delayed.add(service)
        return self.emit(event("delay", service, {"action": "delay", "ms": ms, "jitter_ms": jitter_ms}, self.name))

    def clear_delay(self, service: str) -> Event:
        self.ns.sh(service, f"tc qdisc del dev {DEV} root 2>/dev/null || true")
        self.delayed.discard(service)
        return self.emit(event("delay", service, {"action": "clear_delay"}, self.name))

    def partition(self, a: str, b: str) -> Event:
        ips_a, ips_b = self.ns.ips(a), self.ns.ips(b)
        self.touched |= {a, b}
        self.partitions[(a, b)] = (ips_a, ips_b)
        self.ns.sh(a, _drop_script(ips_b, "-A"))
        self.ns.sh(b, _drop_script(ips_a, "-A"))
        return self.emit(event("partition", pair(a, b), {"action": "partition"}, self.name))

    def heal(self, a: str, b: str) -> Event:
        ips_a, ips_b = self.partitions.pop((a, b), None) or (self.ns.ips(a), self.ns.ips(b))
        self.ns.sh(a, _drop_script(ips_b, "-D"), check=False)
        self.ns.sh(b, _drop_script(ips_a, "-D"), check=False)
        return self.emit(event("partition", pair(a, b), {"action": "heal"}, self.name))

    def teardown(self, alive: Callable[[str], bool]) -> None:
        """Heals and clears through the normal methods (so the events are recorded), then wipes
        every touched namespace. alive(service) skips namespaces that no longer exist."""
        for a, b in list(self.partitions):
            if alive(a) and alive(b):
                self.heal(a, b)
        for s in sorted(self.delayed):
            if alive(s):
                self.clear_delay(s)
        for s in sorted(self.touched):
            if alive(s):
                self.ns.sh(s, WIPE, check=False)
        self.partitions.clear()
        self.delayed.clear()

    def leaks(self, service: str) -> list[str]:
        """Any netem qdisc or VS_FAULT rule left in the service's namespace."""
        out = self.ns.sh(service, f"tc qdisc show dev {DEV}; iptables -S", check=False)
        return [ln for ln in out.splitlines() if "netem" in ln or CHAIN in ln]


def _drop_script(peer_ips: list[str], op: str) -> str:
    """Adds (-A) or deletes (-D) DROP rules for traffic to and from every peer IP."""
    lines = []
    if op == "-A":
        lines += [f"iptables -N {CHAIN} 2>/dev/null || true"]
        for hook in ("INPUT", "OUTPUT"):
            lines.append(f"iptables -C {hook} -j {CHAIN} 2>/dev/null || iptables -I {hook} -j {CHAIN}")
    for ip in peer_ips:
        ip = shlex.quote(ip)
        lines += [f"iptables {op} {CHAIN} -s {ip} -j DROP", f"iptables {op} {CHAIN} -d {ip} -j DROP"]
    return " && ".join(lines) if op == "-A" else "; ".join(lines)


WIPE = "; ".join([
    f"tc qdisc del dev {DEV} root 2>/dev/null",
    f"iptables -D INPUT -j {CHAIN} 2>/dev/null",
    f"iptables -D OUTPUT -j {CHAIN} 2>/dev/null",
    f"iptables -F {CHAIN} 2>/dev/null",
    f"iptables -X {CHAIN} 2>/dev/null",
    "true",
])
