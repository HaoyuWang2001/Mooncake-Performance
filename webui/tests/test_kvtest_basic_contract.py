"""P6.1：kvtest×basic 的单角色契约（场景判定 + 引擎计划。

basic 配置面已统一：顶层 operation 决定角色，params 给出 {num_clients,
num_threads} 矩阵，引擎专属键在 kvtest 块。
"""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)

import benchmark as bm  # noqa: E402
from moonperf.engines.kvtest import plan as kv_plan  # noqa: E402
from moonperf.report import _impl  # noqa: E402
from moonperf.scenarios import base as sb  # noqa: E402


def _bcfg(op="put", combos=None, sizes=None, **over):
    cfg = {
        "scenario": "basic", "engine": "kvtest", "operation": op,
        "work_mode": op, "protocol": "tcp",
        "data_size": sizes or ["8KB"],
        "params": combos or [{"num_clients": 2, "num_threads": 4}],
        "duration": 10, "key_count": 1000,
        "kvtest": {"port_base": 9101 if op in (
            "put", "upsert_from", "put_from") else 9201,
            "local_port_base": 12345},
    }
    cfg.update(over)
    return cfg


def test_basic_single_role_from_operation():
    assert sb.get("basic").single_role({"operation": "put"}) == "writer"
    assert sb.get("basic").single_role({"operation": "upsert_from"}) == "writer"
    assert sb.get("basic").single_role({"operation": "get_buffer"}) == "reader"
    assert sb.get("basic").single_role({"operation": "exist"}) == "reader"
    with pytest.raises(sb.ScenarioError):
        sb.get("basic").single_role({"operation": "notify_http"})
    with pytest.raises(sb.ScenarioError):
        sb.get("basic").single_role({"writer": {"operation": "put_batch"}})


def test_kvtest_single_role_writer_plan():
    combos = [{"num_clients": 2, "num_threads": 4},
              {"num_clients": 1, "num_threads": 2}]
    cfg = _bcfg("put", combos=combos, sizes=["8KB", "1MB"])
    base = sb.plan("basic", cfg)["base"]
    plan = kv_plan.single_role_plan(cfg, base, "writer")
    assert plan["role"] == "writer"
    assert plan["process_mode"] == "single"
    assert plan["split_pod"] is False
    assert plan["clients"] == []
    # 2 sizes × (2 + 1) instances = 6; windows = 4 (combo×size)
    assert len(plan["instances"]) == 6
    assert [e["iid"] for e in plan["instances"]] == list(range(6))
    assert len(plan["windows"]) == 4
    assert [(w["num_clients"], w["num_threads"], w["size"])
            for w in plan["windows"]] == [
        (2, 4, "8KB"), (1, 2, "8KB"), (2, 4, "1MB"), (1, 2, "1MB")]
    assert [w["unit"] for w in plan["windows"]] == [
        "c2_t4_8KB", "c1_t2_8KB", "c2_t4_1MB", "c1_t2_1MB"]
    # 每 window 内端口 port_base + local；实例携带 combo 元数据
    first = plan["instances"][:2]
    assert [(e["local"], e["port"], e["num_threads"], e["unit"])
            for e in first] == [(0, 9101, 4, "c2_t4_8KB"),
                                (1, 9102, 4, "c2_t4_8KB")]
    assert plan["instances"][2]["local"] == 0
    assert plan["instances"][2]["port"] == 9101
    assert plan["readers"] == [] and plan["notify_count"] == 0
    assert len(plan["writers"]) == 6


def test_kvtest_single_role_reader_plan():
    cfg = _bcfg("get_buffer", combos=[{"num_clients": 3, "num_threads": 1}],
                sizes=["8KB"])
    base = sb.plan("basic", cfg)["base"]
    plan = kv_plan.single_role_plan(cfg, base, "reader")
    assert plan["role"] == "reader"
    assert len(plan["instances"]) == 3
    assert [e["iid"] for e in plan["instances"]] == [0, 1, 2]
    assert [e["port"] for e in plan["instances"]] == [9201, 9202, 9203]
    assert plan["writers"] == []
    assert len(plan["readers"]) == 3
    assert plan["windows"][0]["unit"] == "c3_t1_8KB"


def test_single_role_rejects_unknown_role():
    cfg = _bcfg("put")
    base = sb.plan("basic", cfg)["base"]
    with pytest.raises(RuntimeError):
        kv_plan.single_role_plan(cfg, base, "notify")


def test_kvtest_basic_plan_matches_benchmark_entrypoint():
    cfg = _bcfg("put", combos=[{"num_clients": 2, "num_threads": 4}],
                sizes=["8KB"])
    base = sb.plan("basic", cfg)["base"]
    legacy_base = bm.pipeline_plan(cfg, node_count=2)
    assert kv_plan.single_role_plan(cfg, base, "writer")["instances"] == \
        kv_plan.single_role_plan(cfg, legacy_base, "writer")["instances"]


def test_kvtest_plan_routes_basic_to_single_role():
    cfg = _bcfg("put", combos=[{"num_clients": 2, "num_threads": 4}],
                sizes=["8KB", "1MB"])
    plan = bm.kvtest_plan(cfg, node_count=2)
    assert plan["role"] == "writer"
    assert plan["process_mode"] == "single"
    assert plan["readers"] == []
    assert len(plan["instances"]) == 4       # 2 sizes × 2 clients
    cfg = _bcfg("get_buffer", combos=[{"num_clients": 3, "num_threads": 1}],
                sizes=["8KB"])
    plan = bm.kvtest_plan(cfg, node_count=2)
    assert plan["role"] == "reader" and plan["writers"] == []
    assert len(plan["instances"]) == 3


def test_single_role_k8s_roles_skip_empty_side():
    cfg = _bcfg("put")
    plan = bm.kvtest_plan(cfg, node_count=2)
    roles = bm._pipeline_k8s_roles(plan)
    assert [r[0] for r in roles] == ["writer"]
    assert all(r[1] for r in roles)
    cfg = _bcfg("get_buffer")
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


def test_kvtest_basic_csv_is_per_instance_with_basic_header(tmp_path):
    import json
    d = tmp_path
    unit = d / "report" / "c1_t4_8MB"
    unit.mkdir(parents=True)
    pcts = {k: 1.0 for k in ("p50_ms", "p90_ms", "p95_ms", "p99_ms",
                             "p999_ms", "p9999_ms")}
    inst = {"total": 10, "success": 9, "failure": 1, "wall_s": 10.0,
            "bytes": 10 * 1024 * 1024, "avg_ms": 1.0, "min_ms": 0.5,
            "max_ms": 2.0, "pcts": dict(pcts), "thresholds": {},
            "notify": {}, "queue": {}}
    red = {"meta": {"config": "cfg", "scenario": "basic",
                    "engine": "kvtest", "deploy": "ssh"},
           "sizes": {"8MB": {"role_summaries": {}}},
           "instances": [
               dict(inst, role="client", iid=0, node="n1"),
               dict(inst, role="client", iid=1, node="n1")]}
    (unit / "reduced.json").write_text(json.dumps(red), encoding="utf-8")
    cfg = _bcfg("put", combos=[{"num_clients": 1, "num_threads": 4}],
                sizes=["8MB"], key_count=1000)
    rows = _impl.write_scenario_csv(str(d), cfg, "ts", "cfg.json",
                                    None, [], result_dir=str(d))
    assert len(rows) == 2                       # 每实例一行，不含 TOTAL
    assert rows[0]["num_clients"] == 1
    assert rows[0]["num_threads"] == 4
    assert rows[0]["key_count"] == 1000
    assert rows[0]["scenario"] == "basic"
    assert rows[0]["qps"] == 0.9
    head = open(str(d / "cfg.csv"), encoding="utf-8").readline().strip()
    assert head.split(",") == _impl.BASIC_CSV_HEADER
