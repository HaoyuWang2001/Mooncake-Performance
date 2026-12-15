#!/usr/bin/env python3
"""E-495：C 层 etcd 会合屏障——dry-run/未配置跳过、注册即返回、超时报错、
场景钩子优先与回退。"""
import threading
import time

import pytest

from layers.c_run import fixtures
from moonperf.execution import rendezvous
from moonperf.execution import scenario

pytestmark = pytest.mark.layer


def _ctx(**over):
    ctx = fixtures.make_ctx(globals={})
    ctx.update(over)
    return ctx


def test_barrier_skips_dry_run(monkeypatch):
    calls = []
    monkeypatch.setattr(rendezvous._deploy, "_etcd_range",
                        lambda *a: calls.append(a) or {})
    ctx = _ctx(dry_run=True, globals={"etcd_endpoints": "etcd://10.0.0.9"})
    assert rendezvous.barrier(ctx, "readers", 2) == {}
    assert calls == []


def test_barrier_skips_without_endpoints(monkeypatch):
    calls = []
    monkeypatch.setattr(rendezvous._deploy, "_etcd_range",
                        lambda *a: calls.append(a) or {})
    assert rendezvous.barrier(_ctx(), "readers", 2) == {}
    assert calls == []


def test_barrier_returns_when_registered(monkeypatch):
    monkeypatch.setattr(rendezvous._deploy, "_etcd_range",
                        lambda *a: {"k1": "", "k2": ""})
    ctx = _ctx(globals={"etcd_endpoints": "etcd://10.0.0.9"})
    assert set(rendezvous.barrier(ctx, "readers", 2)) == {"k1", "k2"}


def test_barrier_timeout_raises(monkeypatch):
    monkeypatch.setattr(rendezvous.time, "sleep", lambda s: None)
    monkeypatch.setattr(rendezvous._deploy, "_etcd_range", lambda *a: {})
    ctx = _ctx(globals={"etcd_endpoints": "etcd://10.0.0.9"})
    with pytest.raises(RuntimeError, match="registered"):
        rendezvous.barrier(ctx, "writers", 2, timeout_s=0.01)


def test_scenario_hook_takes_priority(monkeypatch):
    calls = []
    monkeypatch.setattr(rendezvous, "barrier",
                        lambda *a, **k: calls.append("barrier"))
    ctx = _ctx(rendezvous=lambda what, ds: calls.append(("hook", what)))
    scenario._rendezvous(ctx, {"readers": [1, 2]}, "readers", "1MB")
    assert calls == [("hook", "readers")]


def test_scenario_falls_back_to_barrier(monkeypatch):
    calls = []
    monkeypatch.setattr(rendezvous, "barrier",
                        lambda ctx, prefix, n, **k: calls.append((prefix, n)))
    scenario._rendezvous(_ctx(), {"readers": [1, 2, 3]}, "readers", "1MB")
    assert calls == [("readers", 3)]


def test_etcd_http_urls_uses_service_resolution(monkeypatch):
    """k8s 模式必须经 kubectl 落 ClusterIP（orchestrator 解析不了 svc DNS）。"""
    calls = []
    monkeypatch.setattr(
        rendezvous._deploy._deploy_session, "resolve_k8s_addr",
        lambda value, cluster: calls.append((value, cluster)) or
        "etcd://10.0.0.9:17779")
    cluster = {"_controller": {"ip": "1.1.1.1"}}
    assert rendezvous._deploy._etcd_http_urls(
        cluster, "etcd://svc.ns:17779") == ["http://10.0.0.9:17779"]
    assert calls and calls[0][0] == "etcd://svc.ns:17779"


def test_kvtest_needs_no_rendezvous():
    from moonperf.execution import engine as engine_mod
    assert engine_mod.Kvtest.needs_rendezvous is False
    assert engine_mod.Python.needs_rendezvous is True


# ---- rank+recall 跨子进程 /start 对齐栅栏（legacy _parallel_start_barrier）----

def test_parallel_barrier_waits_for_peer(tmp_path, monkeypatch):
    logs = []
    monkeypatch.setattr(rendezvous, "log", lambda msg: logs.append(msg))
    ctx = _ctx(flags={"parallel_ready_dir": str(tmp_path),
                      "parallel_ready_role": "rank"})
    errors = []

    def run_barrier():
        try:
            rendezvous.parallel_start_barrier(ctx)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=run_barrier)
    thread.start()
    deadline = time.time() + 2
    while not (tmp_path / "rank.ready").exists() and time.time() < deadline:
        time.sleep(0.01)
    assert (tmp_path / "rank.ready").exists()
    assert thread.is_alive(), "rank must wait until recall publishes readiness"
    assert logs == ["[parallel] rank clients registered; holding /start, "
                    "waiting for recall"]

    (tmp_path / "recall.ready").write_text("peer\n", encoding="utf-8")
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert not errors
    assert ctx["_parallel_ready_done"] is True
    assert logs[-1] == ("[parallel] rank and recall aligned at /start; "
                        "continuing benchmark")


def test_parallel_barrier_noop_states(tmp_path, monkeypatch):
    logs = []
    monkeypatch.setattr(rendezvous, "log", lambda msg: logs.append(msg))
    # 未设 --parallel-ready-dir/role
    rendezvous.parallel_start_barrier(_ctx())
    # dry-run 不发布 marker
    ctx = _ctx(dry_run=True, flags={"parallel_ready_dir": str(tmp_path),
                                    "parallel_ready_role": "rank"})
    rendezvous.parallel_start_barrier(ctx)
    assert not (tmp_path / "rank.ready").exists()
    # one-shot：已对齐过不再等待对端
    ctx = _ctx(flags={"parallel_ready_dir": str(tmp_path),
                      "parallel_ready_role": "recall"},
               _parallel_ready_done=True)
    rendezvous.parallel_start_barrier(ctx)
    assert not (tmp_path / "recall.ready").exists()
    assert logs == []


def test_parallel_barrier_timeout_raises(tmp_path, monkeypatch):
    monkeypatch.setattr(rendezvous, "log", lambda msg: None)
    monkeypatch.setattr(rendezvous.time, "sleep", lambda s: None)
    monkeypatch.setattr(rendezvous, "_PARALLEL_READY_TIMEOUT_S", 0.01)
    ctx = _ctx(flags={"parallel_ready_dir": str(tmp_path),
                      "parallel_ready_role": "rank"})
    with pytest.raises(RuntimeError, match="recall marker not found"):
        rendezvous.parallel_start_barrier(ctx)
    assert not ctx.get("_parallel_ready_done")


def test_parallel_barrier_invalid_role(tmp_path):
    ctx = _ctx(flags={"parallel_ready_dir": str(tmp_path),
                      "parallel_ready_role": "writer"})
    with pytest.raises(RuntimeError, match="invalid parallel ready role"):
        rendezvous.parallel_start_barrier(ctx)


def test_scenario_rendezvous_logs_launched_and_registered(monkeypatch, capsys):
    monkeypatch.setattr(rendezvous, "barrier",
                        lambda ctx, prefix, n, **k: {})
    scenario._rendezvous(_ctx(), {"readers": [1, 2]}, "readers", "1MB")
    out = capsys.readouterr().out
    assert "[pipeline] launched 2 readers, waiting rendezvous" in out
    assert "[pipeline] rendezvous: 2/2 readers registered (" in out


def test_scenario_rendezvous_dry_logs_only_launched(monkeypatch, capsys):
    monkeypatch.setattr(rendezvous, "barrier", lambda *a, **k: {})
    scenario._rendezvous(_ctx(dry_run=True), {"writers": [1]}, "writers", "1MB")
    out = capsys.readouterr().out
    assert "[pipeline] launched 1 writers, waiting rendezvous" in out
    assert "registered" not in out
