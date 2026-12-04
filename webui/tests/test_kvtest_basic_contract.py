"""P6.1：kvtest×basic 的单角色契约（场景判定 + 引擎计划）。"""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)

import benchmark as bm  # noqa: E402
from moonperf.engines.kvtest import plan as kv_plan  # noqa: E402
from moonperf.scenarios import base as sb  # noqa: E402


def _cfg(op, w_cpn=2, r_cpn=3):
    return {
        "scenario": "pipeline", "engine": "kvtest", "operation": op,
        "base_qps": 100, "qps_multiple": 1, "notify_count": 2,
        "writer": {"count_per_node": w_cpn, "port_base": 9101},
        "reader": {"count_per_node": r_cpn, "port_base": 9201},
    }


def test_basic_single_role_from_operation():
    assert sb.get("basic").single_role({"operation": "put"}) == "writer"
    assert sb.get("basic").single_role({"operation": "upsert_from"}) == "writer"
    assert sb.get("basic").single_role({"operation": "get_buffer"}) == "reader"
    assert sb.get("basic").single_role({"operation": "exist"}) == "reader"
    assert sb.get("basic").single_role(
        {"writer": {"operation": "put_batch"}}) == "writer"
    with pytest.raises(sb.ScenarioError):
        sb.get("basic").single_role({"operation": "notify_http"})


def test_kvtest_single_role_writer_plan():
    cfg = _cfg("put")
    base = sb.plan("pipeline", cfg, node_count=3)
    plan = kv_plan.single_role_plan(cfg, base, "writer")
    assert plan["role"] == "writer"
    assert plan["process_mode"] == "single"
    assert plan["split_pod"] is False
    assert plan["clients"] == []
    assert len(plan["instances"]) == 2 * 3
    assert [e["iid"] for e in plan["instances"]] == list(range(6))
    assert plan["readers"] == [] and plan["notify_count"] == 0
    assert len(plan["writers"]) == 6


def test_kvtest_single_role_reader_plan():
    cfg = _cfg("get_buffer")
    base = sb.plan("pipeline", cfg, node_count=2)
    plan = kv_plan.single_role_plan(cfg, base, "reader")
    assert plan["role"] == "reader"
    assert len(plan["instances"]) == 3 * 2
    assert [e["iid"] for e in plan["instances"]] == list(range(6))
    assert plan["writers"] == []
    assert len(plan["readers"]) == 6


def test_single_role_rejects_unknown_role():
    cfg = _cfg("put")
    base = sb.plan("pipeline", cfg, node_count=1)
    with pytest.raises(RuntimeError):
        kv_plan.single_role_plan(cfg, base, "notify")


def test_kvtest_basic_plan_matches_benchmark_entrypoint():
    cfg = _cfg("put")
    base = bm.pipeline_plan(cfg, node_count=2)
    assert kv_plan.single_role_plan(cfg, base, "writer")["instances"] == \
        kv_plan.single_role_plan(cfg, bm.pipeline_plan(cfg, 2), "writer")[
            "instances"]


def test_kvtest_plan_routes_basic_to_single_role():
    cfg = {"scenario": "basic", "engine": "kvtest", "operation": "put",
           "base_qps": 100, "writer": {"count_per_node": 2,
                                       "port_base": 9101}}
    plan = bm.kvtest_plan(cfg, node_count=2)
    assert plan["role"] == "writer"
    assert plan["process_mode"] == "single"
    assert plan["readers"] == []
    assert len(plan["instances"]) == 4
    cfg["operation"] = "get_buffer"
    cfg["reader"] = {"count_per_node": 3, "port_base": 9201}
    plan = bm.kvtest_plan(cfg, node_count=2)
    assert plan["role"] == "reader" and plan["writers"] == []
    assert len(plan["instances"]) == 6


def test_single_role_k8s_roles_skip_empty_side():
    cfg = _cfg("put")
    cfg["scenario"] = "basic"
    plan = bm.kvtest_plan(cfg, node_count=2)
    roles = bm._pipeline_k8s_roles(plan)
    assert [r[0] for r in roles] == ["writer"]
    assert all(r[1] for r in roles)
    cfg["operation"] = "get_buffer"
    cfg["reader"] = {"count_per_node": 2, "port_base": 9201}
    plan = bm.kvtest_plan(cfg, node_count=2)
    assert [r[0] for r in bm._pipeline_k8s_roles(plan)] == ["reader"]


def test_kvtest_basic_meta_carries_basic_scenario():
    from types import SimpleNamespace
    args = SimpleNamespace(deploy="ssh", cluster="c", global_cfg="g",
                           profile="p")
    meta = bm._kvtest_report_meta_base(
        {"scenario": "basic", "protocol": "tcp"}, args, "cfg", "8MB")
    assert meta["scenario"] == "basic" and meta["mode"] == "basic"
    assert meta["engine"] == "kvtest" and meta["deploy"] == "ssh"
