#!/usr/bin/env python3
"""kvtest profiling lifecycle (G1): process-name retarget + wiring contract.

The full scenario needs a live cluster, so the wiring is asserted structurally
against run_kvtest_scenario's source (same style as the other contract tests in
this suite); the two pure helpers are tested directly."""
import inspect
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import benchmark as bm


def test_profiling_starts_pods_concurrently_and_serializes_ledger(monkeypatch):
    import threading
    core = bm.prof_core
    barrier = threading.Barrier(40)
    caller = threading.get_ident()
    ledger = []
    commands = []
    names = ["a", "b"] + ["n{}".format(i) for i in range(38)]
    cluster = {"nodes": {name: {"ip": name} for name in names + ["bad"]}}

    def run(ip, node, cmd, quiet=True):
        commands.append((ip, cmd))
        if ip == "bad":
            raise RuntimeError("target unavailable")
        if "command -v" in cmd:
            return "OK"
        if " status " in cmd:
            # Neither target may proceed until the other has also reached
            # status: this fails if startup regresses to a serial loop.
            barrier.wait(timeout=3)
            return "spdiag is not running" if ip == "a" else "spdiag is running"
        return "123" if "echo $!" in cmd else ""

    def append(rows):
        assert threading.get_ident() == caller
        ledger.extend(rows)

    monkeypatch.setattr(core, "_run", run)
    monkeypatch.setattr(bm, "state_append", append)
    session = core.start_profiling(
        cluster, {"nodes": "auto", "tools": {
            "spdiag": {"enabled": True, "bin": "spdiag"},
            "perf": {"enabled": True, "bin": "perf"}}},
        names + ["bad"], "case", "/logs/profiling")
    assert list(session["tools"]) == names
    assert ("a", "spdiag start") in commands
    assert ("b", "spdiag restart") in commands
    assert {row["node"] for row in ledger} == set(names)
    assert all(tools == {"spdiag": None, "perf": "123"}
               for tools in session["tools"].values())


def test_monitor_proc_pattern_retargeted_to_kvtest_binary():
    matrix = {"tools": {"mem": {"enabled": True,
                                "proc_pattern": "mooncake_benchmark_client"},
                        "urma": {"enabled": False}}}
    out = bm._kvtest_monitor_matrix(matrix, "/opt/bin/mooncake_kvtest")
    assert out is not matrix, "must copy: args._matrix is shared across configs"
    assert out["tools"]["mem"]["proc_pattern"] == "mooncake_kvtest"
    # the shared matrix stays untouched for a later basic/pipeline config
    assert matrix["tools"]["mem"]["proc_pattern"] == "mooncake_benchmark_client"


def test_monitor_proc_pattern_explicit_wins():
    matrix = {"tools": {"mem": {"enabled": True,
                                "proc_pattern": "my_custom_client"}}}
    out = bm._kvtest_monitor_matrix(matrix, "mooncake_kvtest")
    assert out["tools"]["mem"]["proc_pattern"] == "my_custom_client"

    empty = {"tools": {"mem": {"enabled": True, "proc_pattern": ""}}}
    out = bm._kvtest_monitor_matrix(empty, "mooncake_kvtest")
    assert out["tools"]["mem"]["proc_pattern"] == "mooncake_kvtest"


def test_monitor_proc_pattern_no_matrix_no_mem():
    assert bm._kvtest_monitor_matrix(None, "mooncake_kvtest") is None
    matrix = {"tools": {"urma": {"enabled": True}}}
    out = bm._kvtest_monitor_matrix(matrix, "mooncake_kvtest")
    assert "mem" not in out["tools"]


def test_kvtest_scenario_wires_profiling_lifecycle():
    src = inspect.getsource(bm.run_kvtest_scenario)
    # session state + profile matrix are read at the top
    assert "matrix = getattr(args, \"_matrix\", None)" in src
    assert "profile_sess = None" in src
    # whole_run + per_stage starts, both targeting node-level monitors
    assert src.count("prof_core.start_profiling(") == 2
    assert src.count("_profiling_targets(") == 2
    assert 'matrix.get("trigger", "whole_run") == "whole_run"' in src
    # success, STOP and failure paths all stop + collect
    assert src.count("_stop_profiling(") == 3
    stop_seg = src.split("except StopRequested:", 1)[1].split("raise", 1)[0]
    assert "_stop_profiling(" in stop_seg
    fail_seg = src.rsplit("except Exception as exc:", 1)[1]
    assert fail_seg.index("_stop_profiling(") < \
        fail_seg.index("reap_state_entries(cluster)")


def test_kvtest_scenario_retargets_monitors_before_starting():
    src = inspect.getsource(bm.run_kvtest_scenario)
    assert "_kvtest_monitor_matrix(" in src
    assert src.index("_kvtest_monitor_matrix(") < \
        src.index("prof_core.start_profiling(")


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            if len(inspect.signature(fn).parameters) == 0:
                fn()
    print("PASS test_kvtest_profiling")


def test_service_discovery_by_namespace_and_role_without_mutating_workers(monkeypatch):
    cluster = {"_controller": {}, "nodes": {"bench": {"ip": "1"}}}
    calls = []

    def run(controller, args, check=False):
        import json
        calls.append(args)
        assert args[2:5] == ["get", "pods", "-l"]
        pods = ["master-0"] if args[5] == "role=master" else ["store-0", "store-1"]
        items = [{"metadata": {"name": pod}, "status": {
            "podIP": "10.0.0.1", "phase": "Running",
            "conditions": [{"type": "Ready", "status": "True"}]}}
            for pod in pods]
        # Pending, unready and terminating pods must not be selected.
        items += [
            {"metadata": {"name": "pending"}, "status": {"phase": "Pending"}},
            {"metadata": {"name": "unready"}, "status": {
                "phase": "Running", "podIP": "10.0.0.2"}},
            {"metadata": {"name": "terminating", "deletionTimestamp": "now"},
             "status": {"phase": "Running", "podIP": "10.0.0.3",
                        "conditions": [{"type": "Ready", "status": "True"}]}}]
        return json.dumps({"items": items}), 0

    monkeypatch.setattr(bm, "controller_run", run)
    nodes = bm._spdiag_service_nodes(
        cluster, {"master_addr": "mc-master.prod.svc.cluster.local:50051"},
        {"tools": {"spdiag": {"enabled": True}}})
    assert len(nodes) == 3
    assert {n["_pod"] for n in nodes.values()} == {"master-0", "store-0", "store-1"}
    assert all(n["_ns"] == "prod" for n in nodes.values())
    assert set(cluster["nodes"]) == {"bench"}
    assert calls[1][5] == "role=store"
    # etcd mode has no RPC master_addr; discover from the metrics Service DNS.
    etcd_nodes = bm._spdiag_service_nodes(
        cluster, {"master_type": "etcd", "master_addr": "",
                  "master_metrics_url": "http://mc-master.prod.svc.cluster.local:17702/metrics"},
        {"tools": {"spdiag": {"enabled": True}}})
    assert set(etcd_nodes) == set(nodes)
    # Explicit namespace works even when no master DNS is configured.
    explicit_nodes = bm._spdiag_service_nodes(
        cluster, {}, {"tools": {"spdiag": {"enabled": True, "namespace": "rank-prod"}}})
    assert len(explicit_nodes) == 3
    assert all(n["_ns"] == "rank-prod" for n in explicit_nodes.values())
    # rank+recall children each read their own global.json and share one profile.
    profile = {"tools": {"spdiag": {"enabled": True}}}
    for namespace in ("mooncake-rank", "mooncake-recall"):
        targets = bm._spdiag_service_nodes(
            cluster, {"master_type": "etcd", "master_addr": "",
                      "master_metrics_url":
                          "http://mooncake-master.{}.svc.cluster.local:17702/metrics".format(namespace)},
            profile)
        assert len(targets) == 3
        assert all(n["_ns"] == namespace for n in targets.values())
    assert "namespace" not in profile["tools"]["spdiag"]



def test_service_only_spdiag_is_collected_without_worker_registration(monkeypatch, tmp_path):
    core = bm.prof_core
    cluster = {"nodes": {"bench": {"ip": "client"}}}
    commands, pulls = [], []

    def run(ip, target, cmd, quiet=True):
        commands.append((ip, cmd))
        return "OK" if "command -v" in cmd else "is running" if " status " in cmd else ""

    monkeypatch.setattr(core, "_run", run)
    monkeypatch.setattr(core, "scp_pull", lambda ip, target, src, dst:
                        pulls.append((ip, dst)))
    monkeypatch.setattr(core, "spdiag_tree_mod", None)
    monkeypatch.setattr(bm, "state_remove", lambda rows: None)
    session = core.start_profiling(
        cluster, {"tools": {"spdiag": {"enabled": True, "bin": "spdiag"},
                            "perf": {"enabled": True, "bin": "perf"}}},
        [], "kvtest", "/remote", spdiag_nodes={
            "service-prod-master-0": {"ip": "master"},
            "service-prod-store-0": {"ip": "store"}})
    core.stop_and_collect(cluster, session, str(tmp_path))
    assert len(pulls) == 2
    assert {ip for ip, _ in pulls} == {"master", "store"}
    assert all("perf" not in cmd for _, cmd in commands)
    assert sum(cmd == "spdiag restart" for _, cmd in commands) == 2
    assert set(cluster["nodes"]) == {"bench"}



def test_ssh_services_resolve_master_fabric_ip_and_store():
    cluster = {"nodes": {"master": {"ip": "m", "fabric_ip": "192.168.1.1"},
                         "store": {"ip": "s"}, "bench": {"ip": "b"}}}
    nodes = bm._spdiag_service_nodes(
        cluster, {"master_addr": "192.168.1.1:50051", "mooncake_store_nodes": ["store"]},
        {"tools": {"spdiag": {"enabled": True}}})
    assert set(nodes) == {"master", "store"}


def test_spdiag_retries_without_restarting_successful_uncertain_start(monkeypatch):
    import pytest
    core = bm.prof_core
    monkeypatch.setattr(core.time, "sleep", lambda delay: None)
    config = {"bin": "spdiag", "start_retries": 2, "retry_delay_s": 0}
    # Status timeout is retried before starting.
    commands = []
    def status_timeout(ip, node, cmd):
        commands.append(cmd)
        if len(commands) == 1:
            raise TimeoutError("status timed out")
        return "spdiag is not running" if "status" in cmd else "started"
    monkeypatch.setattr(core, "_run", status_timeout)
    core._start_spdiag("a", {}, config, "a")
    assert commands.count("spdiag start") == 1
    # Start timed out after SHM was created: do not restart/reset that SHM.
    commands.clear()
    def uncertain_start(ip, node, cmd):
        commands.append(cmd)
        if cmd == "spdiag start":
            raise TimeoutError("response lost")
        return "spdiag is not running" if len(commands) == 1 else "spdiag is running"
    monkeypatch.setattr(core, "_run", uncertain_start)
    core._start_spdiag("a", {}, config, "a")
    assert commands.count("spdiag start") == 1
    assert "spdiag restart" not in commands
    # Permanent failure is bounded to one initial attempt plus two retries.
    commands.clear()
    def unavailable(ip, node, cmd):
        commands.append(cmd)
        raise TimeoutError("unreachable")
    monkeypatch.setattr(core, "_run", unavailable)
    with pytest.raises(TimeoutError):
        core._start_spdiag("a", {}, config, "a")
    assert len(commands) == 3


def test_deferred_spdiag_starts_only_when_launched_and_collects(monkeypatch, tmp_path):
    core = bm.prof_core
    commands = []
    def run(ip, node, cmd, quiet=True):
        commands.append(cmd)
        if "command -v" in cmd:
            return "OK"
        if " status " in cmd:
            return "spdiag is not running"
        return ""
    monkeypatch.setattr(core, "_run", run)
    monkeypatch.setattr(core, "scp_pull", lambda *a: None)
    monkeypatch.setattr(core, "spdiag_tree_mod", None)
    monkeypatch.setattr(bm, "state_remove", lambda *a: None)
    cluster = {"nodes": {"pod": {"ip": "1"}}}
    matrix = {"tools": {"spdiag": {"enabled": True, "bin": "spdiag", "start_delay_s": 60}}}
    session = core.start_profiling(cluster, matrix, ["pod"], "case", "/logs",
                                   defer_spdiag=True)
    assert session is not None and session["tools"] == {}
    assert not any("spdiag" in cmd for cmd in commands)
    assert matrix["tools"]["spdiag"]["enabled"] is True
    core.launch_deferred_spdiag(session)
    session["_spdiag_thread"].join(timeout=3)
    assert not session["_spdiag_thread"].is_alive()
    assert session["tools"]["pod"] == {"spdiag": None}
    core.stop_and_collect(cluster, session, str(tmp_path))
    assert any("spdiag show" in cmd for cmd in commands)
    commands.clear()
    cancelled = core.start_profiling(cluster, matrix, ["pod"], "case", "/logs",
                                     defer_spdiag=True)
    core.stop_and_collect(cluster, cancelled, str(tmp_path))
    core.launch_deferred_spdiag(cancelled)
    assert "_spdiag_thread" not in cancelled
    assert not any("spdiag" in cmd for cmd in commands)


def test_spdiag_delay_counts_from_formal_measurement(monkeypatch):
    import ast
    from types import SimpleNamespace
    tree = ast.parse(inspect.getsource(bm.run_kvtest_scenario))
    wait_node = next(n for n in ast.walk(tree)
                     if isinstance(n, ast.FunctionDef) and n.name == "_wait_window")
    for delay, warmup, duration, expected in [(60, 10, 80, 170), (0, 0, 5, 100),
                                               (60, 0, 30, None)]:
        now = [100.0]
        launches = []
        clock = SimpleNamespace(time=lambda: now[0],
            sleep=lambda seconds: now.__setitem__(0, now[0] + seconds),
            strftime=lambda *a: "ETA", localtime=lambda *a: None)
        namespace = dict(dry=False, time=clock, log=lambda *a: None,
            _Heartbeat=lambda *a: SimpleNamespace(tick=lambda: None),
            hb_interval=60, warmup_duration=warmup, ds="8MB",
            cfg={"_kvtest_start_epochs": {"8MB": 100}},
            profile_sess={"_deferred_spdiag": {"delay": delay}},
            _check_stop=lambda: None,
            prof_core=SimpleNamespace(launch_deferred_spdiag=lambda s: launches.append(now[0])))
        exec(compile(ast.Module(body=[wait_node], type_ignores=[]), "<wait-window>", "exec"), namespace)
        namespace["_wait_window"](warmup + duration, "measurement")
        assert launches == ([] if expected is None else [expected])


def test_deferred_spdiag_keeps_memory_monitor_immediate(monkeypatch):
    core = bm.prof_core
    commands, rows = [], []
    def run(ip, node, cmd, quiet=True):
        commands.append(cmd)
        return "OK" if "command -v" in cmd else "777" if "echo $!" in cmd else ""
    monkeypatch.setattr(core, "_run", run)
    monkeypatch.setattr(core, "scp_push", lambda *a: None)
    monkeypatch.setattr(bm, "state_append", lambda entries: rows.extend(entries))
    matrix = {"tools": {"spdiag": {"enabled": True, "bin": "spdiag"},
                         "mem": {"enabled": True, "bin": "bash"}}}
    session = core.start_profiling({"nodes": {"pod": {"ip": "1"}}},
        matrix, ["pod"], "case", "/logs", defer_spdiag=True)
    assert session["tools"]["pod"] == {"mem": "777"}
    assert session["_deferred_spdiag"]["delay"] == 60
    assert len(rows) == 1
    assert not any("spdiag" in cmd for cmd in commands)
