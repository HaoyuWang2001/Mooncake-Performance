#!/usr/bin/env python3
"""E-495：C 层 etcd 会合屏障——dry-run/未配置跳过、注册即返回、超时报错、
场景钩子优先与回退。"""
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
