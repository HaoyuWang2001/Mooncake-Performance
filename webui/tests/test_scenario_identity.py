"""P3：场景轴（basic | pipeline）拥有负载身份，runner 只做编排。

- `moonperf/scenarios/base.py` 是唯一场景注册表；
- basic 拥有 combo×size 矩阵与 combo 单元命名；
- pipeline 拥有 writer/reader 规划与 size 单元命名；
- benchmark 的公开函数只是委托（行为不变），kvtest 计划建立在 pipeline
  基础计划之上（引擎侧拆分，不进 scenarios 包）。
"""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import benchmark as bm
from moonperf.scenarios import base as sb


def _basic_cfg(**over):
    cfg = {"scenario": "basic", "engine": "python",
           "operation": "put",
           "data_size": ["128KB", "8MB"],
           "params": [{"num_clients": 4, "num_threads": 8},
                      {"num_clients": 2, "num_threads": 4}]}
    cfg.update(over)
    return cfg


def _pipe_cfg(**over):
    cfg = {"scenario": "pipeline", "engine": "python",
           "base_qps": 100, "qps_multiple": 2, "notify_count": 3,
           "writer": {"count_per_node": 2, "port_base": 9101,
                      "notify_threads": 5},
           "reader": {"count_per_node": 3, "port_base": 9201,
                      "num_threads": 7}}
    cfg.update(over)
    return cfg


def test_scenario_registry_exposes_basic_and_pipeline():
    assert sb.SCENARIO_NAMES == ("basic", "pipeline")
    assert sb.get("basic").NAME == "basic"
    assert sb.get("pipeline").NAME == "pipeline"
    assert sb.get("basic").ROLES == ()
    assert sb.get("pipeline").ROLES == ("writer", "reader")
    with pytest.raises(sb.ScenarioError):
        sb.get("kvtest")                     # 引擎名不是场景
    with pytest.raises(sb.ScenarioError):
        sb.plan("unknown", {})


def test_basic_plan_is_size_outer_combo_inner():
    cfg = _basic_cfg()
    plan = sb.plan("basic", cfg)
    # sizes outer, params inner (remote value.bin rebuilt once per size)
    assert plan["runs"] == [
        (4, 8, "128KB"), (2, 4, "128KB"),
        (4, 8, "8MB"), (2, 4, "8MB")]
    assert bm.build_runs(cfg) == plan["runs"]
    with pytest.raises(RuntimeError):
        sb.plan("basic", _basic_cfg(params=[]))
    with pytest.raises(RuntimeError):
        sb.plan("basic", _basic_cfg(data_size=[]))


def test_pipeline_plan_shape_and_qps():
    cfg = _pipe_cfg()
    plan = sb.plan("pipeline", cfg, node_count=3)
    assert bm.pipeline_plan(cfg, node_count=3) == plan
    assert len(plan["writers"]) == 2 * 3
    assert len(plan["readers"]) == 3 * 3
    assert plan["per_node_qps"] == 200
    assert plan["total_qps"] == 600
    assert plan["per_writer_qps"] == 100
    assert plan["notify_count"] == 3
    assert plan["writer_port_base"] == 9101
    assert plan["reader_port_base"] == 9201
    assert [w["port"] for w in plan["writers"][:3]] == [9101, 9102, 9101]
    with pytest.raises(RuntimeError):
        sb.plan("pipeline", _pipe_cfg(client={"count_per_node": 1}))


def test_scenario_units_basic_vs_pipeline():
    name = "benchmark_c2_t4_8MB.writer.log"
    assert sb.unit_of("basic", name) == (
        ("basic", 2, 4, "8MB"), "c2_t4_8MB", "c2×t4 · 8MB", 2, 4, "8MB")
    assert sb.unit_of("pipeline", name) == (
        ("size", "8MB"), "8MB", "8MB", 2, 4, "8MB")
    assert bm._unit_of(name, "basic") == sb.unit_of("basic", name)
    assert bm._unit_of(name, "pipeline") == sb.unit_of("pipeline", name)
    # 旧命名无法解析 combo：basic 退化为一个 all 单元
    assert sb.unit_of("basic", "legacy.log")[0] == ("size", "all")


def test_unit_groups_share_key_shape():
    paths = ["a/benchmark_c2_t4_8MB.writer.log",
             "a/benchmark_c2_t4_8MB.reader.log",
             "a/benchmark_c8_t1_8MB.writer.log"]
    g = sb.unit_groups("basic", paths)
    assert list(g) == [("basic", 2, 4, "8MB"), ("basic", 8, 1, "8MB")]
    assert len(g[("basic", 2, 4, "8MB")]["paths"]) == 2
    assert bm._unit_groups(paths, "basic") == g
    # kvtest 旧产物按 pipeline 形态分组
    assert bm._unit_of("x.kvtest_8MB.stats.json", "kvtest") == \
        sb.unit_of("pipeline", "x.kvtest_8MB.stats.json")


def test_kvtest_plan_builds_on_pipeline_base():
    cfg = _pipe_cfg(
        writer_and_reader_in_one_pod=True,
        writer={"count_per_node": 2, "port_base": 9101,
                "notify_threads": 5},
        reader={"count_per_node": 2, "port_base": 9201,
                "num_threads": 7})
    plan = bm.kvtest_plan(cfg, node_count=2)
    assert plan["split_pod"] is True
    assert len(plan["clients"]) == 4
    assert len(plan["writers"]) == len(plan["readers"]) == 4
    assert plan["per_writer_qps"] == 100         # 200 per node / 2 clients
    assert plan["writer_port_base"] == 9101
