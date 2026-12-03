#!/usr/bin/env python3
"""spdiag 服务端目标：配置显式、通道隔离、日志两态、产物校验。

配置契约（见 configs/README.md 与 benchmark-rules skill）：
- k8s: namespace + pod_selectors 必填，缺失告警并跳过，禁止回退推断；
- ssh: service_nodes 必填，缺失告警并跳过；
- 服务端 Pod 只跑 spdiag，不注册为 benchmark worker，不设数量上限；
- 正常路径每个操作只允许一条「动作 + 数量」日志，失败逐目标 WARN；
- spdiag show 为空不算收集成功。
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import benchmark as bm  # noqa: E402
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__)))), "profiling"))
import prof_core  # noqa: E402


def _pod(name, role="store", phase="Running", ready=True, ip="10.0.0.9"):
    status = {"phase": phase, "podIP": ip,
              "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}
    return {"metadata": {"name": name, "namespace": "ns"},
            "spec": {"nodeName": "worker-1"}, "status": status}


def test_k8s_namespace_is_required_and_never_derived(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(bm, "controller_run",
                        lambda *a, **k: calls.append(a) or ("{}", 0))
    out = bm._spdiag_service_targets(
        {"_controller": {}},
        {"tools": {"spdiag": {"enabled": True,
                              "pod_selectors": {"master": "role=master"}}}})
    assert out == {}
    assert calls == [], "must not query pods without an explicit namespace"
    assert "namespace is required" in capsys.readouterr().out


def test_k8s_pod_selectors_are_required(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(bm, "controller_run",
                        lambda *a, **k: calls.append(a) or ("{}", 0))
    out = bm._spdiag_service_targets(
        {"_controller": {}},
        {"tools": {"spdiag": {"enabled": True, "namespace": "prod"}}})
    assert out == {}
    assert calls == []
    assert "pod_selectors is required" in capsys.readouterr().out


def test_k8s_all_matching_pods_are_included_without_a_cap(monkeypatch, capsys):
    def run(_controller, args, check=False):
        assert args[:5] == ["-n", "prod", "get", "pods", "-l"]
        selector = args[5]
        if selector == "role=master":
            return json.dumps({"items": [_pod("master-0", "master")]}), 0
        return json.dumps({"items": [
            _pod("store-{}".format(i)) for i in range(6)
        ] + [
            _pod("pending", phase="Pending"),
            _pod("unready", ready=False),
            {"metadata": {"name": "terminating", "namespace": "ns",
                          "deletionTimestamp": "2026-12-03T00:00:00Z"},
             "status": {"phase": "Running", "podIP": "10.0.0.9",
                        "conditions": [{"type": "Ready", "status": "True"}]}},
        ]}), 0

    monkeypatch.setattr(bm, "controller_run", run)
    out = bm._spdiag_service_targets(
        {"_controller": {}},
        {"tools": {"spdiag": {
            "enabled": True, "namespace": "prod",
            "pod_selectors": {"master": "role=master", "store": "role=store"}}}})
    # 1 master + 6 store; no cap, only Running/Ready/non-terminating
    assert len(out) == 7, out
    assert {n["_role"] for n in out.values()} == {"master", "store"}
    assert all(n["_service"] and n.get("_node_name") == "worker-1"
               for n in out.values())
    # normal path: no per-pod console line (details only in benchmark.log)
    console = capsys.readouterr().out
    assert "store-0" not in console and "master-0" not in console


def test_k8s_empty_pod_selectors_is_explicit_off(monkeypatch):
    calls = []
    monkeypatch.setattr(bm, "controller_run",
                        lambda *a, **k: calls.append(a) or ("{}", 0))
    out = bm._spdiag_service_targets(
        {"_controller": {}},
        {"tools": {"spdiag": {"enabled": True, "namespace": "prod",
                              "pod_selectors": {}}}})
    assert out == {}
    assert calls == []


def test_ssh_service_nodes_required_and_explicit(monkeypatch, capsys):
    cluster = {"nodes": {"master": {"ip": "m"}, "store": {"ip": "s"}}}
    out = bm._spdiag_service_targets(
        cluster, {"tools": {"spdiag": {"enabled": True}}})
    assert out == {}
    assert "service_nodes is required" in capsys.readouterr().out

    out = bm._spdiag_service_targets(
        cluster, {"tools": {"spdiag": {
            "enabled": True, "service_nodes": ["master", "store", "ghost"]}}})
    assert set(out) == {"master", "store"}
    assert "unknown node 'ghost'" in capsys.readouterr().out


def test_cross_channel_keys_are_warned_and_ignored(monkeypatch, capsys):
    monkeypatch.setattr(bm, "controller_run", lambda *a, **k: ("{}", 0))
    bm._spdiag_service_targets(
        {"_controller": {}},
        {"tools": {"spdiag": {"enabled": True, "namespace": "prod",
                              "pod_selectors": {},
                              "service_nodes": ["m"]}}})
    out = capsys.readouterr().out
    assert "service_nodes only applies to configs/_ssh" in out

    bm._spdiag_service_targets(
        {"nodes": {}},
        {"tools": {"spdiag": {"enabled": True, "service_nodes": [],
                              "namespace": "prod",
                              "pod_selectors": {"store": "role=store"}}}})
    out = capsys.readouterr().out
    assert "namespace only applies to configs/_k8s" in out
    assert "pod_selectors only applies to configs/_k8s" in out


def _fake_start_run(ip, node, cmd, quiet=True):
    if "command -v" in cmd or "test -x" in cmd:
        return "OK"
    if " status " in cmd:
        return "is running"
    return ""


def test_service_targets_run_only_spdiag_and_stay_out_of_workers(
        monkeypatch, tmp_path, capsys):
    client = {"ip": "c"}
    service = {"ip": "s", "_pod": "pod-a", "_ns": "prod", "_service": True,
               "_role": "store", "kind": "k8s-pod"}
    nodes = {"client": client, "service-store-pod-a": service}
    monkeypatch.setattr(prof_core, "_run", _fake_start_run)
    monkeypatch.setattr(prof_core, "scp_push", lambda *a, **k: None)
    monkeypatch.setattr(prof_core, "get_node", lambda c, n: nodes[n])
    monkeypatch.setattr(bm, "state_append", lambda *a, **k: None)
    matrix = {"nodes": "auto", "trigger": "whole_run",
              "tools": {"spdiag": {"enabled": True, "bin": "spdiag",
                                   "sudo": False},
                        "mem": {"enabled": True, "bin": "bash",
                                "sudo": False, "interval_s": 1,
                                "proc_pattern": "p"}}}
    cluster = {"nodes": {"client": client}}
    sess = prof_core.start_profiling(
        cluster, matrix, ["client"], "cfg", "/remote/out",
        service_targets={"service-store-pod-a": service})
    assert sess and set(sess["tools"]) == {"client", "service-store-pod-a"}
    assert set(sess["tools"]["service-store-pod-a"]) == {"spdiag"}
    assert sess["service_nodes"] == {"service-store-pod-a"}
    # the caller's cluster must not gain external pods as workers
    assert set(cluster["nodes"]) == {"client"}

    out = capsys.readouterr().out
    start_lines = [l for l in out.splitlines() if "[profile] start:" in l]
    assert len(start_lines) == 1, out
    assert "client 1/1" in start_lines[0]
    assert "service 1/1: spdiag [store 1]" in start_lines[0]
    # per-target start success is only in benchmark.log, not console
    assert "spdiag restart on" not in out


def test_empty_spdiag_show_is_a_failure(monkeypatch, tmp_path, capsys):
    node = {"ip": "s", "_pod": "pod-a", "_ns": "prod", "_service": True,
            "_role": "store", "kind": "k8s-pod"}
    pulls = []

    def run(ip, n, cmd, quiet=True):
        if " show > " in cmd:
            return ""
        return "EMPTY" if "test -s" in cmd else ""

    monkeypatch.setattr(prof_core, "_run", run)
    monkeypatch.setattr(prof_core, "scp_pull",
                        lambda *a, **k: pulls.append(a))
    monkeypatch.setattr(prof_core, "get_node", lambda c, n: node)
    monkeypatch.setattr(bm, "state_remove", lambda *a, **k: None)
    session = {"tools": {"service-store-pod-a": {"spdiag": None}},
               "matrix_tools": {"spdiag": {"bin": "spdiag", "sudo": False}},
               "remote_out_dir": "/pw/logs/ts/profiling/cfg",
               "cfg": "cfg", "service_nodes": {"service-store-pod-a"},
               "node_configs": {"service-store-pod-a": node}}
    prof_core.stop_and_collect({"nodes": {}}, session, str(tmp_path))
    out = capsys.readouterr().out
    assert "spdiag show empty on svc-store-pod-a" in out
    assert pulls == [], "an empty show must not be collected as success"
    assert "collect: 1 targets (client 0, service 1), 0 files" in out
    assert "1 collect error" in out


def test_collect_summary_counts_client_and_service_separately():
    results = [("c1", ["spdiag.show.txt", "mem.host.csv"], 0),
               ("c2", ["spdiag.show.txt", "mem.host.csv"], 0),
               ("service-master-m", ["spdiag.show.txt"], 0)]
    msg = prof_core._collect_summary(
        results, {"service-master-m"})
    assert msg.startswith(
        "[profile] collect: 3 targets (client 2, service 1), 5 files"), msg
    assert "spdiag.show.txt×3" in msg
