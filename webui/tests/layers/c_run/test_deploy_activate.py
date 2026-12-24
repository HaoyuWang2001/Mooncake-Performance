#!/usr/bin/env python3
"""E-490：C 面 run 级准备——适配器活化与缓存、容量探测接线、会合树清理。"""
import pytest

from layers.c_run import fixtures

pytestmark = pytest.mark.layer


@pytest.fixture
def port(monkeypatch):
    p = fixtures.FakePort()
    monkeypatch.setattr(fixtures.deploy_module, "deployment_for",
                        lambda cluster: p)
    return p


def test_activate_caches_port_and_records(port):
    ctx = fixtures.make_ctx()
    fixtures.SshDeploy().activate(ctx)
    assert ctx["cluster"]["_deployment"] is port
    assert port.events == ["activate"]


def test_activate_reuses_cached_port(port):
    ctx = fixtures.make_ctx()
    d = fixtures.SshDeploy()
    d.activate(ctx)
    d.exec(ctx, "n1", "echo hi")
    assert port.events == ["activate", "exec"]      # 不重复构造适配器


def test_activate_writes_pod_workspace(port):
    port.activate_info = {"settings": {"pod_workspace": "/pod/work"}}
    ctx = fixtures.make_ctx()
    fixtures.K8sDeploy().activate(ctx)
    assert ctx["globals"]["_pod_workspace"] == "/pod/work"


def test_probe_store_capacity_delegates(port, monkeypatch):
    calls = []
    monkeypatch.setattr(fixtures.capacity_module, "discover_store_capacity",
                        lambda c, g: calls.append("discover"))
    monkeypatch.setattr(fixtures.capacity_module, "log_store_capacity",
                        lambda g: calls.append("log"))
    fixtures.SshDeploy().probe_store_capacity(fixtures.make_ctx())
    assert calls == ["discover", "log"]


def test_wipe_rendezvous_tree_without_endpoints(port, monkeypatch):
    calls = []
    monkeypatch.setattr(fixtures.deploy_module, "_etcd_delete_prefix",
                        lambda *a: calls.append(a))
    fixtures.SshDeploy().wipe_rendezvous_tree(
        fixtures.make_ctx(globals={"etcd_endpoints": ""}))
    assert calls == []


def test_wipe_rendezvous_tree_calls_delete(port, monkeypatch):
    calls = []

    def fake_delete(cluster, endpoints, prefix):
        calls.append((endpoints, prefix))
        return 3

    monkeypatch.setattr(fixtures.deploy_module, "_etcd_delete_prefix",
                        fake_delete)
    fixtures.SshDeploy().wipe_rendezvous_tree(fixtures.make_ctx(
        globals={"etcd_endpoints": "etcd://10.0.0.9:2379"}))
    assert calls == [("etcd://10.0.0.9:2379", "mcbench/")]


def test_wipe_rendezvous_tree_swallows_errors(port, monkeypatch):
    def boom(*a):
        raise RuntimeError("etcd down")

    monkeypatch.setattr(fixtures.deploy_module, "_etcd_delete_prefix", boom)
    fixtures.SshDeploy().wipe_rendezvous_tree(fixtures.make_ctx(
        globals={"etcd_endpoints": "etcd://10.0.0.9:2379"}))   # 不抛


# ---- store 容量解析（min 规则）--------------------------------------------

def test_store_capacity_min_rule():
    a, b, eff, src = fixtures.capacity_module.store_capacity_resolution(
        {"store_total_size": "2GB", "_store_total_auto": 1000})
    assert a == 2 * 1024 ** 3 and b == 1000
    assert eff == 1000 and src == "min(configured,probed)"


def test_store_capacity_single_sources():
    assert fixtures.capacity_module.store_capacity_resolution(
        {"store_total_size": "1GB"}) == (1024 ** 3, None, 1024 ** 3,
                                         "configured")
    assert fixtures.capacity_module.store_capacity_resolution(
        {"_store_total_auto": 500}) == (None, 500, 500, "probed")
    assert fixtures.capacity_module.store_capacity_resolution(
        {}) == (None, None, None, "none")


def test_store_metric_usage_shared_vsegment_tier(monkeypatch):
    rk = fixtures.remove_keys_module
    monkeypatch.setattr(
        rk, "_fetch_master_metrics_text",
        lambda c, g: ("master_memory_tier_in_use 0\n"
                      "mooncake_vsegment_total_capacity_bytes 1000\n"
                      "mooncake_vsegment_allocated_bytes 400\n", "test"))
    g = {"master_metrics_url": "http://m:1/metrics"}
    snap = rk._store_usage_snapshot(None, g)
    assert snap["allocated"] == 400 and snap["total"] == 1000
    assert not rk._store_snapshot_is_clean(snap)
    # Missing allocated gauge -> unknown snapshot, never read as clean.
    monkeypatch.setattr(
        rk, "_fetch_master_metrics_text",
        lambda c, g: ("master_memory_tier_in_use 0\n"
                      "mooncake_vsegment_total_capacity_bytes 1000\n", "test"))
    assert rk._store_usage_snapshot(None, g) is None


def test_capacity_probe_vsegment_tier(monkeypatch):
    rk = fixtures.remove_keys_module
    monkeypatch.setattr(
        rk, "_fetch_master_metrics_text",
        lambda c, g: ("master_memory_tier_in_use 0\n"
                      "mooncake_vsegment_total_capacity_bytes 1000000\n"
                      "mooncake_vsegment_allocated_bytes 500000\n", "test"))
    g = {"master_metrics_url": "http://m:1/metrics"}
    assert fixtures.capacity_module.discover_store_capacity(None, g) == 1000000
    assert g["_store_free_auto"] == 500000
