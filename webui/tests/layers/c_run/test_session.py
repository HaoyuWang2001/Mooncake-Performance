#!/usr/bin/env python3
"""E-496：run 前置数据——cluster_session（env 会话键）与计划落地。

resources 段（create_workers/upload_files）在 execute 之前就要读
scenario_params / cluster_session / 远端坐标；本组锁定其内容与时机。
"""
import pytest

from layers.c_run import fixtures
from moonperf.deployments import session
from moonperf.execution import scenario as scenario_mod
from moonperf.scenarios import base as scenario_base

pytestmark = pytest.mark.layer

CFG = {
    "scenario": "basic",
    "protocol": "tcp",
    "data_size": ["1MB"],
    "params": [{"num_clients": 1, "num_threads": 2}],
    "operation": "put",
    "client_node": "n1",
    "key_prefix": "mc_bench",
    "key_count": 1000,
    "batch_size": 4,
    "duration": 0,
}


def _cluster(**over):
    cluster = {"nodes": {"n1": {"ip": "10.0.0.1"}}}
    cluster.update(over)
    return cluster


def test_build_cluster_session_http():
    globals_cfg = {"master_type": "http",
                   "master_addr": "10.0.0.2:9000",
                   "metadata_server": "http://10.0.0.2:9000/metadata",
                   "etcd_endpoints": "etcd://10.0.0.2:2379",
                   "local_buffer_size": "2GB",
                   "tenant_id": "t1"}
    out = session.build_cluster_session(_cluster(), globals_cfg, "/r")
    assert out["SETUP_MASTER_TYPE"] == "http"
    assert out["SETUP_MASTER_ADDR"] == "10.0.0.2:9000"
    assert out["SETUP_METADATA_SERVER"] == "http://10.0.0.2:9000/metadata"
    # http 模式下 etcd 仍供 pipeline 会合使用
    assert out["SETUP_ETCD_ENDPOINTS"] == "etcd://10.0.0.2:2379"
    assert out["SETUP_LOCAL_BUFFER_SIZE"] == str(2 * 1024 ** 3)
    assert out["SETUP_TENANT_ID"] == "t1"
    assert out["BENCH_REMOTE_DATA_DIR"] == "/r/data"


def test_build_cluster_session_etcd_omits_http_keys():
    out = session.build_cluster_session(
        _cluster(), {"master_type": "etcd",
                     "etcd_endpoints": "etcd://10.0.0.2:2379"}, "/r")
    assert out["SETUP_ETCD_ENDPOINTS"] == "etcd://10.0.0.2:2379"
    assert "SETUP_MASTER_ADDR" not in out
    assert "SETUP_METADATA_SERVER" not in out


def test_build_cluster_session_ub_auto_is_blank():
    out = session.build_cluster_session(
        _cluster(), {"master_type": "etcd", "etcd_endpoints": "etc",
                     "protocol": {"ub": {"device": "auto"}}}, "/r")
    assert out["SETUP_UB_DEVICE"] == ""


def test_resolve_venv_named():
    cluster = _cluster(venvs={"mock": "/venv/mock/bin/python",
                              "lab": "/venv/lab/bin/python"})
    assert session.resolve_venv(cluster, {"venv": "mock"}) == \
        "/venv/mock/bin/python"


def test_resolve_venv_single_auto():
    cluster = _cluster(venvs={"only": "/venv/bin/python"})
    assert session.resolve_venv(cluster, {}) == "/venv/bin/python"


def test_resolve_venv_unknown_lists_available():
    cluster = _cluster(venvs={"mock": "/a", "lab": "/b"})
    with pytest.raises(RuntimeError, match="available: lab, mock"):
        session.resolve_venv(cluster, {"venv": "nope"})


def test_resolve_venv_legacy_string():
    assert session.resolve_venv(_cluster(venv="/legacy/bin/python"), {}) == \
        "/legacy/bin/python"


def test_scenario_params_keys():
    p = scenario_base.scenario_params(CFG, "ssh")
    assert p["BENCH_SCENARIO"] == "basic"
    assert p["BENCH_WORK_MODE"] == "ssh"
    assert p["BENCH_OPERATION"] == "put"
    assert p["SETUP_PROTOCOL"] == "tcp"
    assert p["BENCH_DATA_SIZE"] == "1MB"
    assert p["BENCH_BATCH_SIZE"] == ""        # 非 batch 操作
    assert p["BENCH_PUT_RATIO"] == ""         # 非混比操作
    assert p["ORCH_CPU_SHARD"] == "0"


def test_scenario_params_batch_and_ratio():
    cfg = dict(CFG, operation="put_batch")
    assert scenario_base.scenario_params(cfg, "")["BENCH_BATCH_SIZE"] == "4"
    cfg = dict(CFG, operation="put/get", put_ratio=30)
    assert scenario_base.scenario_params(cfg, "")["BENCH_PUT_RATIO"] == "30"


def test_prepare_fills_plan_before_resources():
    workload = {"engine": "python", "scenario": "basic", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": CFG}}
    plan = scenario_mod.Basic().plan(workload)
    ctx = fixtures.make_ctx(
        globals={"remote_dir": "/r", "remote_results_dir": "/r/res"},
        cluster_session={"SETUP_MASTER_TYPE": "http"})
    scenario_mod.Basic().prepare(ctx, plan)
    assert plan["cluster_session"] == {"SETUP_MASTER_TYPE": "http"}
    assert plan["scenario_params"]["BENCH_SCENARIO"] == "basic"
    assert plan["workers"] == ["n1"]
    assert plan["remote_dir"] == "/r/scripts"
    assert plan["remote_log_dir"] == "/r/res/t/logs"
    assert plan["runner"] == "/r/scripts/run_benchmark_basic.sh"


def test_pipeline_prepare_uses_pipeline_runner():
    cfg = {k: v for k, v in CFG.items()
           if k not in ("params", "operation", "client_node")}
    cfg["scenario"] = "pipeline"
    cfg.update({"writer": {"count_per_node": 1, "port_base": 9101},
                "reader": {"count_per_node": 1, "port_base": 9201,
                           "num_threads": 1}})
    workload = {"engine": "python", "scenario": "pipeline", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    plan = scenario_mod.Pipeline().plan(workload)
    scenario_mod.Pipeline().prepare(
        fixtures.make_ctx(globals={"remote_dir": "/r", "remote_results_dir": "/r/res"}), plan)
    assert plan["runner"] == "/r/scripts/run_benchmark_pipeline.sh"
    assert plan["scenario_params"]["BENCH_SCENARIO"] == "pipeline"


def test_prepare_requires_cluster_session():
    """B 未接线 cluster_session 时显式报错（不做静默兜底）。"""
    workload = {"engine": "python", "scenario": "basic", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": CFG}}
    plan = scenario_mod.Basic().plan(workload)
    ctx = fixtures.make_ctx()
    ctx.pop("cluster_session")
    with pytest.raises(KeyError):
        scenario_mod.Basic().prepare(ctx, plan)


def test_pipeline_params_carry_rendezvous_scope():
    cfg = {k: v for k, v in CFG.items()
           if k not in ("params", "operation", "client_node")}
    cfg["scenario"] = "pipeline"
    cfg.update({"writer": {"count_per_node": 1, "port_base": 9101},
                "reader": {"count_per_node": 1, "port_base": 9201,
                           "num_threads": 1}})
    workload = {"engine": "python", "scenario": "pipeline", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    plan = scenario_mod.Pipeline().plan(workload)
    ctx = fixtures.make_ctx(ts="T9", globals={"remote_dir": "/r",
                                              "remote_results_dir": "/r/res",
                                              "rendezvous_timeout_s": 90})
    scenario_mod.Pipeline().prepare(ctx, plan)
    p = plan["scenario_params"]
    assert p["BENCH_RUN_ID"] == "T9"
    assert p["BENCH_RENDEZVOUS_TIMEOUT"] == "90"
    assert p["BENCH_OPERATION"] == ""            # pipeline 清空 basic-only
    assert p["BENCH_WRITER_COUNT"] == str(len(plan["writers"]))
