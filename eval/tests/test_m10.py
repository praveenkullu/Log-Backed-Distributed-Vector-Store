"""M10 fault backends. The docker backends run against FakeDocker, a stateful stand-in for the
docker CLI (containers, restart policies, tc qdiscs, iptables chains), so the tests need no
daemon. TestRealDocker repeats the brief's assertions on two throwaway containers and is
skipped when no Docker daemon is reachable."""

import os
import re
import shlex
import shutil
import subprocess
import sys
import time
import uuid

import numpy as np
import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "eval"))
import faults  # noqa: E402
from driverlib import writers  # noqa: E402
from faults.base import Runner  # noqa: E402
from faults.docker_local import DockerLocal  # noqa: E402
from faults.docker_swarm import DockerSwarm  # noqa: E402
from faults.netem import CHAIN  # noqa: E402
from faults.noop import Noop  # noqa: E402


class FakeContainer:
    def __init__(self, cid, service, ip, policy="on-failure"):
        self.cid, self.service, self.ip, self.policy = cid, service, ip, policy
        self.running, self.paused = True, False
        self.qdisc = None             # "netem delay 50ms" while delayed
        self.chain = False            # VS_FAULT exists
        self.hooks = set()            # {"INPUT", "OUTPUT"} jumping to VS_FAULT
        self.rules = set()            # ("-s"|"-d", ip)


class FakeDocker(Runner):
    """Interprets the docker commands the backends issue. A killed container whose restart
    policy is not "no" comes straight back, as an orchestrator would: the backend must stop that."""

    def __init__(self, services=("shard-0-r0", "shard-0-r1", "router"), project="vectorstore"):
        self.project = project
        self.c = {f"c{i}": FakeContainer(f"c{i}", s, f"10.0.0.{i + 2}") for i, s in enumerate(services)}
        self.calls = []

    def by_service(self, s):
        return next(c for c in self.c.values() if c.service == s)

    def blocked(self, a, b):
        """True if a packet between services a and b is dropped in either namespace."""
        ca, cb = self.by_service(a), self.by_service(b)
        def drops(c, peer):
            return c.chain and c.hooks and (("-s", peer.ip) in c.rules or ("-d", peer.ip) in c.rules)
        return drops(ca, cb) or drops(cb, ca)

    def run(self, argv, check=True):
        self.calls.append(argv)
        assert argv[0] == "docker"
        cmd, args = argv[1], argv[2:]
        if cmd == "ps":
            want = dict(a.split("=", 1)[1].split("=", 1) for a in args if a.startswith("label="))
            return "".join(f"{c.cid}\n" for c in self.c.values()
                           if want.get("com.docker.compose.service") == c.service
                           and want.get("com.docker.compose.project") == self.project)
        if cmd == "inspect":
            fmt, c = args[1], self.c[args[2]]
            if "RestartPolicy" in fmt:
                return c.policy + "\n"
            if "State" in fmt:
                return f"{str(c.running).lower()} {str(c.paused).lower()}\n"
            return f"{c.ip} \n"
        if cmd == "update":
            self.c[args[2]].policy = args[1]
            return ""
        c = self.c.get(args[-1]) if cmd in ("kill", "stop", "start", "pause", "unpause") else None
        if cmd in ("kill", "stop"):
            c.running = False
            c.qdisc, c.chain, c.hooks, c.rules = None, False, set(), set()  # the netns died with it
            if c.policy != "no" and cmd == "kill":
                c.running = True  # restart policy fires
            return ""
        if cmd == "start":
            c.running = True
            return ""
        if cmd in ("pause", "unpause"):
            c.paused = cmd == "pause"
            return ""
        if cmd == "run":
            target = self.c[args[args.index("--net") + 1].split(":", 1)[1]]
            if not target.running:
                if check:
                    raise RuntimeError("container is not running")
                return ""
            return self.sh(target, args[-1])
        raise AssertionError(f"unexpected docker command {argv}")

    def sh(self, c, script):
        out = []
        for seg in re.split(r";|&&|\|\|", script):
            t = shlex.split(seg.replace("2>/dev/null", ""))
            if not t or t == ["true"]:
                continue
            if t[:2] == ["tc", "qdisc"]:
                if t[2] == "replace":
                    c.qdisc = " ".join(t[t.index("root") + 1:])
                elif t[2] == "del":
                    c.qdisc = None
                elif t[2] == "show":
                    out.append(f"qdisc {c.qdisc or 'noqueue'} 0: root")
                continue
            assert t[0] == "iptables", t
            op = t[1]
            if op == "-N":
                c.chain = True
            elif op == "-X":
                c.chain = False
            elif op == "-F":
                c.rules = set()
            elif op == "-S":
                out += [f"-N {CHAIN}"] * c.chain + [f"-A {h} -j {CHAIN}" for h in sorted(c.hooks)]
                out += [f"-A {CHAIN} {d} {ip} -j DROP" for d, ip in sorted(c.rules)]
            elif op == "-C":
                pass
            elif t[2] in ("INPUT", "OUTPUT"):
                (c.hooks.add if op == "-I" else c.hooks.discard)(t[2])
            else:
                rule = (t[3], t[4])
                (c.rules.add if op == "-A" else c.rules.discard)(rule)
        return "\n".join(out) + "\n"


def valid(ev):
    writers.validate_record("events.jsonl", ev, "test")
    return ev


def all_methods(f, a="shard-0-r0", b="shard-0-r1"):
    evs = [f.kill(a), f.restart(a), f.stop(a), f.restart(a), f.pause(a, 30), f.restart(a),
           f.partition(a, b), f.heal(a, b), f.delay(a, 50, 5), f.clear_delay(a), f.note("cable pulled", a)]
    return evs


def test_noop_events_and_state():
    seen = []
    f = Noop(effect=lambda action, target: seen.append((action, target)))
    evs = all_methods(f)
    for ev in evs:
        valid(ev)
    assert [e["params"]["action"] for e in evs] == ["kill", "restart", "stop", "restart", "pause", "restart",
                                                    "partition", "heal", "delay", "clear_delay", "note"]
    assert evs[6]["target"] == "shard-0-r0<->shard-0-r1" and evs[0]["backend"] == "noop"
    assert [e["t_us"] for e in evs] == sorted(e["t_us"] for e in evs)
    assert ("kill", "shard-0-r0") in seen
    f.kill("x")
    assert not f.is_up("x") and not f.wait_until_up("x", 0.05)
    f.teardown()
    assert f.is_up("x") and f.events[-1]["kind"] == "restart"


def test_noop_pause_expires():
    f = Noop()
    f.pause("router", 0.1)
    assert not f.is_up("router")
    assert f.wait_until_up("router", 2.0, poll_s=0.02)


def test_event_rejects_off_schema():
    with pytest.raises(ValueError):
        faults.event("stop", "x", {"action": "stop"}, "noop")
    with pytest.raises(ValueError):
        faults.event("kill", "x", {}, "noop")


def test_docker_local_events_valid():
    d = FakeDocker()
    with DockerLocal(runner=d) as f:
        evs = all_methods(f)
    for ev in evs:
        valid(ev)
    assert {e["backend"] for e in evs} == {"docker_local", "netem"}
    assert [e["backend"] for e in evs if e["kind"] in ("partition", "delay")] == ["netem"] * 4


def test_docker_local_kill_stays_down_until_restart():
    d = FakeDocker()
    with DockerLocal(runner=d) as f:
        f.kill("shard-0-r1")
        assert not f.is_up("shard-0-r1"), "restart policy healed the fault"
        assert d.by_service("shard-0-r1").policy == "no"
        assert f.is_up("shard-0-r0")
        f.restart("shard-0-r1")
        assert f.is_up("shard-0-r1") and d.by_service("shard-0-r1").policy == "on-failure"
        f.stop("shard-0-r0")
        assert not f.is_up("shard-0-r0")
        assert ["docker", "stop", "-t", "10", "c0"] in d.calls
    assert f.is_up("shard-0-r0") and d.by_service("shard-0-r0").policy == "on-failure"


def test_docker_local_partition_and_delay():
    d = FakeDocker()
    with DockerLocal(runner=d) as f:
        f.partition("shard-0-r0", "router")
        assert d.blocked("shard-0-r0", "router") and not d.blocked("shard-0-r1", "router")
        f.heal("shard-0-r0", "router")
        assert not d.blocked("shard-0-r0", "router")
        f.delay("router", 50, 10)
        assert d.by_service("router").qdisc == "netem delay 50ms 10ms"
        f.clear_delay("router")
        assert d.by_service("router").qdisc is None
        with pytest.raises(ValueError):
            f.delay("router", 0)


def test_no_rules_leak_after_aborted_run():
    """Every fault left in place by an exception is undone by the backend's teardown."""
    d = FakeDocker()
    with pytest.raises(KeyboardInterrupt):
        with DockerLocal(runner=d) as f:
            f.partition("shard-0-r0", "router")
            f.partition("shard-0-r1", "router")
            f.delay("shard-0-r0", 100)
            f.delay("router", 20, 5)
            f.pause("shard-0-r1", 600)
            f.kill("shard-0-r0")      # its netns (and its rules) die with it
            raise KeyboardInterrupt
    for s in ("shard-0-r0", "shard-0-r1", "router"):
        assert f.netem.leaks(s) == [], s
        assert f.is_up(s)
        assert d.by_service(s).policy == "on-failure"
    assert not d.blocked("shard-0-r1", "router")
    f.teardown()  # idempotent


def test_leaks_reports_rules():
    d = FakeDocker()
    f = DockerLocal(runner=d)
    f.delay("router", 5)
    f.partition("router", "shard-0-r0")
    assert any("netem" in ln for ln in f.netem.leaks("router"))
    assert any(CHAIN in ln for ln in f.netem.leaks("shard-0-r0"))
    f.teardown()
    assert f.netem.leaks("router") == [] and f.netem.leaks("shard-0-r0") == []


class FakeSwarm(Runner):
    """Manager and node runners in one: records (host, argv); answers service ps."""

    def __init__(self):
        self.calls, self.replicas = [], {"vectorstore_shard-0-r1": 1, "vectorstore_router": 1}

    def on(self, host):
        outer = self

        class R(Runner):
            def run(self, argv, check=True):
                return outer.handle(host, argv, check)
        return R()

    def handle(self, host, argv, check):
        self.calls.append((host, argv))
        if argv[1:3] == ["service", "ps"]:
            if not self.replicas.get(argv[3]):
                return ""
            return "node-b\n" if "{{.Node}}" in argv else "Running 3 seconds ago\n"
        if argv[1:3] == ["service", "scale"]:
            name, n = argv[-1].split("=")
            self.replicas[name] = int(n)
            return ""
        if argv[1] == "ps":
            return "cid9\n"
        return ""


def test_docker_swarm_kill_scales_to_zero_after_sigkill():
    sw = FakeSwarm()
    f = DockerSwarm(sw.on("manager"), node_runner=sw.on)
    ev = valid(f.kill("shard-0-r1"))
    assert ev["params"]["swarm"] == "scaled_to_0"
    kill = sw.calls.index(("node-b", ["docker", "kill", "--signal", "KILL", "cid9"]))
    scale = sw.calls.index(("manager", ["docker", "service", "scale", "-d", "vectorstore_shard-0-r1=0"]))
    assert kill < scale, "the kill must be ungraceful: SIGKILL before Swarm's SIGTERM"
    assert not f.is_up("shard-0-r1")
    valid(f.restart("shard-0-r1"))
    assert sw.replicas["vectorstore_shard-0-r1"] == 1 and f.is_up("shard-0-r1")
    valid(f.stop("router"))
    assert ("manager", ["docker", "service", "scale", "vectorstore_router=0"]) in sw.calls
    f.teardown()
    assert sw.replicas["vectorstore_router"] == 1


def test_docker_swarm_netem_runs_on_the_task_node():
    sw = FakeSwarm()
    with DockerSwarm(sw.on("manager"), node_runner=sw.on) as f:
        valid(f.delay("router", 30))
    runs = [(h, a) for h, a in sw.calls if a[1] == "run"]
    assert runs and all(h == "node-b" for h, _ in runs)
    assert "container:cid9" in runs[0][1]
    assert "tc qdisc del" in runs[-1][1][-1]  # teardown cleared it


def test_make():
    assert faults.make("noop").name == "noop"
    assert faults.make("docker_local", runner=FakeDocker()).name == "docker_local"
    assert faults.make("docker_swarm", manager="mgr").manager.host == "mgr"
    with pytest.raises(ValueError):
        faults.make("cloud_vm")


def _docker_ok():
    if not shutil.which("docker"):
        return False
    return subprocess.run(["docker", "info"], capture_output=True).returncode == 0


@pytest.mark.skipif(not _docker_ok(), reason="no Docker daemon")
class TestRealDocker:
    """The brief's assertions on two `sleep infinity` containers: no vector store needed."""

    @pytest.fixture
    def pair(self):
        tag = uuid.uuid4().hex[:8]
        net, a, b = f"vsfault-{tag}", f"vsfault-a-{tag}", f"vsfault-b-{tag}"
        sh = lambda *c: subprocess.run(c, check=True, capture_output=True)  # noqa: E731
        sh("docker", "network", "create", net)
        for n in (a, b):
            sh("docker", "run", "-d", "--name", n, "--network", net, "--restart", "on-failure",
               "--cap-add", "NET_RAW", "alpine:3.20", "sleep", "infinity")
        yield a, b
        subprocess.run(["docker", "rm", "-f", a, b], capture_output=True)
        subprocess.run(["docker", "network", "rm", net], capture_output=True)

    @staticmethod
    def rtt_ms(src, dst_ip):
        out = subprocess.run(["docker", "exec", src, "ping", "-c", "3", "-W", "1", dst_ip], capture_output=True,
                             text=True)
        if out.returncode != 0:
            return None
        return float(re.search(r"= [\d.]+/([\d.]+)/", out.stdout).group(1))

    def test_brief_assertions(self, pair):
        a, b = pair
        f = DockerLocal(containers={"a": a, "b": b})
        ip_b = f.netem.ns.ips("b")[0]
        try:
            assert f.is_up("a")
            f.kill("a")
            time.sleep(1)
            assert not f.is_up("a")
            f.restart("a")
            assert f.wait_until_up("a", 10)
            assert self.rtt_ms(a, ip_b) is not None
            f.partition("a", "b")
            assert self.rtt_ms(a, ip_b) is None
            f.heal("a", "b")
            assert self.rtt_ms(a, ip_b) is not None
            f.delay("b", 100)
            assert self.rtt_ms(a, ip_b) > 90
            f.clear_delay("b")
            assert self.rtt_ms(a, ip_b) < 50
            f.delay("a", 50)
            f.partition("a", "b")
            raise KeyboardInterrupt
        except KeyboardInterrupt:
            pass
        finally:
            f.teardown()
        assert f.netem.leaks("a") == [] and f.netem.leaks("b") == []


# --- F3 / F4 through the driver, against the fake cluster and the noop backend ---------------

from test_m9 import PARTITIONS, SHARDS, ExactWithout, Fakes, base_of, dataset, records, run_driver  # noqa: E402,F401

import driver  # noqa: E402
from driverlib.faultruns import full_gt  # noqa: E402
from driverlib.placement import hash_partition  # noqa: E402
from driverlib.recall import recall_at_k  # noqa: E402


@pytest.fixture
def fake_env(monkeypatch):
    for k, v in {"VS_SHARD_COUNT": SHARDS, "VS_PARTITIONS": PARTITIONS, "VS_REPLICATION_FACTOR": 2}.items():
        monkeypatch.setenv(k, str(v))
    return monkeypatch


def noop_on(fakes, effect):
    """make_faults for driver.main: a Noop whose effect hits the run's FakeCluster."""
    return lambda args, sink: Noop(sink, effect=lambda action, target: effect(fakes.clusters[-1], action, target))


def test_f4_sweep_records_coverage_and_full_recall(dataset, tmp_path, fake_env):
    def effect(fc, action, target):
        if target.startswith("shard-"):
            i = int(target.split("-")[1])
            (fc.down_shards.add if action in ("kill", "stop") else fc.down_shards.discard)(i)

    fakes = Fakes(base_of(dataset))
    try:
        dirs = driver.main(["--profile", "single", "--data", str(dataset), "--out", str(tmp_path), "--figure", "f4",
                            "--preload", "2000", "--queries", "30", "--kill-seed", "0", "--fault-backend", "noop"],
                           connect=fakes, make_faults=noop_on(fakes, effect))
    finally:
        fakes.close()
    steps, lat, evs = (records(dirs[0], f) for f in ("steps.jsonl", "latency.jsonl", "events.jsonl"))
    assert [s["shards_reachable"] for s in steps] == [2, 1]
    assert steps[0]["coverage"] == 1.0 and steps[0]["recall_at_10"] == 1.0
    assert steps[1]["coverage"] == 0.5 and steps[1]["missing_partitions"]
    lost = int(evs[0]["target"].split("-")[1])
    assert [e["target"] for e in evs[:2]] == [f"shard-{lost}-r0", f"shard-{lost}-r1"]
    assert all(e["kind"] == "kill" for e in evs[:2]) and evs[-1]["kind"] == "restart"  # teardown brought it back

    # Recall is against the full ground truth: exactly what exact search without the lost shard's
    # partitions finds, scored with the one recall definition.
    base = base_of(dataset)
    eng = ExactWithout([p for p in range(PARTITIONS) if p % SHARDS == lost])
    eng.insert(np.arange(2000), base[:2000])
    q = np.asarray(driver.read_fbin(str(dataset / "query.fbin"))[:30])
    gt = full_gt(base, 2000, q)
    assert steps[1]["recall_at_10"] == pytest.approx(recall_at_k([eng.search(x, 10) for x in q], gt))
    per_query = [r["recall_at_10"] for r in lat if r["step"] == 1]
    assert len(per_query) == 30 and np.mean(per_query) == pytest.approx(steps[1]["recall_at_10"])



def test_f3_full_replay_recovery(dataset, tmp_path, fake_env):
    fake_env.setenv("VS_CHECKPOINT_INTERVAL_SEC", "0")
    rate = 4000.0  # records/s the fake replays at

    def effect(fc, action, target):
        if target == "shard-0-r1":
            if action in ("kill", "stop"):
                fc.replica_down = True
            elif action == "restart":
                fc.replica_down = False
                fc.lose_index(rate)

    fakes = Fakes(base_of(dataset))
    orig = fakes.__call__

    def connect(args, cfg, r):
        t, bg = orig(args, cfg, r)
        args.shard_addr = fakes.clusters[-1].addr  # the victim's Shard service is the fake's
        return t, bg

    try:
        dirs = driver.main(["--profile", "single", "--data", str(dataset), "--out", str(tmp_path), "--figure", "f3",
                            "--preload", "2000", "--tail", "400", "--queries", "20", "--victim", "shard-0-r1",
                            "--sample-ms", "20", "--recall-every-s", "0.1", "--recall-target", "0.99",
                            "--recovery-timeout-s", "30"],
                           connect=connect, make_faults=noop_on(fakes, effect))
    finally:
        fakes.close()
    rec, evs = records(dirs[0], "recovery.jsonl"), records(dirs[0], "events.jsonl")
    assert [(e["target"], e["params"]["action"]) for e in evs] == [
        ("shard-0-r1", "stop"), ("sidecar-0-r1", "kill"), ("sidecar-0-r1", "restart"), ("shard-0-r1", "restart")]
    assert {r["mode"] for r in rec} == {"full_replay"}
    owned = [p for p in range(PARTITIONS) if p % SHARDS == 0]
    size = sum(hash_partition("default", i, PARTITIONS) in owned for i in range(2400))
    assert all(r["index_size"] == size and r["target_offset"] == size for r in rec)
    applied = [r["applied_offset"] for r in rec]
    assert applied == sorted(applied) and applied[0] < size and applied[-1] == size
    last = rec[-1]
    assert last["caught_up"] and last["recall_target_met"]
    caught = next(r["t_us"] for r in rec if r["caught_up"])
    # The whole log (2400 records, both shards' partitions interleaved) replays at `rate`.
    assert 0.2 * 2400 / rate * 1e6 < caught < 2400 / rate * 1e6 + 1.0e6
    first = next(r["recall_at_10"] for r in rec if r["recall_at_10"] is not None)  # stamped on completion
    assert first < 0.99
