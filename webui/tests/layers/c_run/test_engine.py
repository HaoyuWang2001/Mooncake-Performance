#!/usr/bin/env python3
"""E-487：引擎轴第一批——realize 物理拓扑、kvtest 适配分派、文件清单、
场景计划的引擎输入（role / cfg / base）。"""
import pytest

from layers.c_run import fixtures

pytestmark = pytest.mark.layer


def test_python_realize_marks_batch_processes():
    plan = {"runs": [(2, 4, "8MB"), (2, 4, "1MB")]}
    out = fixtures.engine_module.Python().realize(plan)
    assert [p["kind"] for p in out["processes"]] == ["batch", "batch"]
    assert out["processes"][0] == {"kind": "batch", "clients": 2,
                                   "threads": 4, "size": "8MB"}


def test_python_realize_marks_managed_processes():
    plan = {"writers": [{"gid": 1, "port": 9101}],
            "readers": [{"index": 0, "port": 9201}]}
    out = fixtures.engine_module.Python().realize(plan)
    kinds = [(p["kind"], p.get("role")) for p in out["processes"]]
    assert kinds == [("managed", "writer"), ("managed", "reader")]
    assert out["processes"][0]["port"] == 9101


def test_kvtest_realize_uses_single_role_adapter(monkeypatch):
    calls = []
    monkeypatch.setattr(
        fixtures.kvtest_plan_module, "single_role_plan",
        lambda cfg, base, role: calls.append((role, base)) or {"ok": role})
    plan = {"role": "writer", "cfg": {}, "base": {"writers": []}}
    out = fixtures.engine_module.Kvtest().realize(plan)
    assert calls == [("writer", {"writers": []})]
    assert out["ok"] == "writer"
    assert out["role"] == "writer"


def test_kvtest_realize_pipeline_uses_adapt(monkeypatch):
    calls = []
    monkeypatch.setattr(
        fixtures.kvtest_plan_module, "adapt_plan",
        lambda cfg, plan, n: calls.append(n) or {"ok": "adapt"})
    out = fixtures.engine_module.Kvtest().realize(
        {"cfg": {}, "node_count": 3, "writers": [], "readers": []})
    assert calls == [3]
    assert out["ok"] == "adapt"
    assert out["node_count"] == 3


def test_files_lists():
    py = fixtures.engine_module.Python().files({})
    assert "run_benchmark_basic.sh" in py
    assert "mooncake_benchmark_client.py" in py
    kv = fixtures.engine_module.Kvtest().files(
        {"cfg": {"kvtest": {"binary_local": "/opt/kvtest"}}})
    assert "run_kvtest.sh" in kv
    assert "/opt/kvtest" in kv


def test_basic_plan_carries_engine_inputs():
    cfg = {"data_size": ["8MB", "1MB"],
           "params": [{"num_clients": 2, "num_threads": 3},
                      {"num_clients": 1, "num_threads": 1}],
           "operation": "put", "target_qps": 40}
    out = fixtures.basic_scenario_module.plan(cfg)
    assert out["role"] == "writer"
    assert out["cfg"] is cfg
    assert out["node_count"] == 1
    assert out["sizes"] == ["8MB", "1MB"]
    assert out["combos"] == [(2, 3), (1, 1)]
    assert out["runs"] == [
        (2, 3, "8MB"), (1, 1, "8MB"),
        (2, 3, "1MB"), (1, 1, "1MB")]
    base = out["base"]
    assert base["role"] == "writer" and base["sizes"] == ["8MB", "1MB"]
    assert base["combos"] == [(2, 3), (1, 1)]
    assert base["total_qps"] == 40 and base["node_count"] == 1


def test_pipeline_plan_carries_cfg():
    cfg = {"data_size": ["1MB"],
           "writer": {"count_per_node": 1},
           "reader": {"count_per_node": 1}}
    out = fixtures.pipeline_scenario_module.plan(cfg)
    assert out["cfg"] is cfg
    assert out["node_count"] == 1
    assert len(out["writers"]) == 1 and len(out["readers"]) == 1
