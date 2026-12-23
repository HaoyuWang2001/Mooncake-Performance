"""E-526：basic 配置面统一——共享键对齐 + params/client_node + 引擎专属键归块。"""
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from moonperf.config import _workload  # noqa: E402
from moonperf.execution import scenario as scenario_mod  # noqa: E402
from moonperf.scenarios import base as sb  # noqa: E402


def _load(rel):
    return _workload._load(os.path.join(ROOT, rel))


def _basic(**over):
    cfg = {
        "scenario": "basic", "protocol": "tcp", "operation": "put",
        "work_mode": "put", "data_size": ["8KB"],
        "params": [{"num_clients": 1, "num_threads": 4}],
        "client_node": "n1", "duration": 10, "key_count": 1000,
        "kvtest": {"port_base": 9101, "local_port_base": 12345},
    }
    cfg.update(over)
    return cfg


def _ctx(nodes, controller=False, deploy="ssh"):
    cluster = {"nodes": {n: {"ip": "10.0.0.%d" % (i + 1)}
                         for i, n in enumerate(nodes)}}
    if controller:
        cluster["_controller"] = {"ip": "1.1.1.1"}
    return {
        "ts": "T", "ts_dir": "/tmp/res", "deploy": deploy,
        "dry_run": False, "flags": {},
        "cluster": cluster,
        "globals": {"remote_dir": "/r", "remote_results_dir": "/r/res"},
        "cluster_session": {"SETUP_MASTER_TYPE": "http"},
        "check_stop": lambda: None,
        "stop_exception": RuntimeError,
    }


def test_basic_config_shared_keys_aligned():
    py_put = _load("configs/python/basic/put.json")
    kv_put = _load("configs/kvtest/basic/smoke/put.json")
    py_get = _load("configs/python/basic/get.json")
    kv_get = _load("configs/kvtest/basic/smoke/get.json")
    for py_cfg, kv_cfg in ((py_put, kv_put), (py_get, kv_get)):
        py_keys = set(py_cfg) - {"engine"}
        kv_keys = set(kv_cfg) - {"engine", "kvtest"}
        assert py_keys == kv_keys, sorted(py_keys ^ kv_keys)
        assert "kvtest" not in py_cfg
        assert kv_cfg["engine"] == "kvtest"
        assert kv_cfg["operation"] == py_cfg["operation"]
        for key in ("params", "client_node", "data_size", "duration",
                    "warmup", "key_prefix", "key_count", "target_qps",
                    "batch_size", "cpu_shard"):
            assert key in py_cfg and key in kv_cfg, key
    kv = kv_put["kvtest"]
    assert "key_pool_size" not in kv          # pipeline 专属
    for key in ("binary", "binary_local", "port_base", "local_port_base",
                "verify_level", "verify_sample_bytes",
                "verify_sample_step_bytes", "verify_fail_op"):
        assert key in kv, key
    assert kv["port_base"] == 9101
    assert kv_get["operation"] == "get" and py_get["operation"] == "get"
    # e2e smoke 同为统一 schema（无 writer/reader 块，port_base 归 kvtest）
    e2e = json.load(open(os.path.join(
        ROOT, "webui/tests/e2e/configs/kvtest_basic_smoke.json"),
        encoding="utf-8"))
    assert "params" in e2e and "kvtest" in e2e
    assert "port_base" in e2e["kvtest"]
    for blk in ("writer", "reader", "client"):
        assert blk not in e2e


def test_basic_config_shape_guards():
    b = sb.get("basic")
    for blk in ("writer", "reader", "client"):
        with pytest.raises(sb.ScenarioError, match=blk):
            b.plan(_basic(**{blk: {"count_per_node": 1}}))
    with pytest.raises(sb.ScenarioError, match="params"):
        b.plan(_basic(num_clients=1))
    with pytest.raises(sb.ScenarioError, match="num_threads"):
        b.plan(_basic(num_threads=2))
    for key, val in (("binary", "mooncake_kvtest"), ("port_base", 9101),
                     ("local_port_base", 12345), ("verify_level", "size"),
                     ("key_pool_size", 128)):
        with pytest.raises(sb.ScenarioError, match="kvtest"):
            b.plan(_basic(**{key: val}))
    with pytest.raises(sb.ScenarioError, match="requires params"):
        b.plan({"operation": "put", "data_size": ["8KB"]})
    with pytest.raises(sb.ScenarioError, match="requires params"):
        b.plan(_basic(params=[]))
    with pytest.raises(sb.ScenarioError, match="duplicate"):
        b.plan(_basic(params=[{"num_clients": 1, "num_threads": 2},
                               {"num_clients": 1, "num_threads": 2}]))
    with pytest.raises(sb.ScenarioError, match="positive"):
        b.plan(_basic(params=[{"num_clients": 0, "num_threads": 2}]))
    with pytest.raises(sb.ScenarioError, match="operation"):
        b.plan(_basic(operation="get_from"))


def test_pipeline_rejects_basic_params():
    cfg = {"scenario": "pipeline", "protocol": "tcp",
           "data_size": ["8KB"],
           "params": [{"num_clients": 1, "num_threads": 2}],
           "writer": {"count_per_node": 1}, "reader": {"count_per_node": 1}}
    with pytest.raises(sb.ScenarioError, match="params"):
        sb.plan("pipeline", cfg, 1)


def test_basic_ssh_client_node_pins_workers():
    """ssh 模式 basic 负载钉在 client_node（两引擎同一 prepare 路径）。"""
    for engine in ("python", "kvtest"):
        cfg = _basic(client_node="n2")
        workload = {"engine": engine, "scenario": "basic", "deploy": "ssh",
                    "workload": {"name": "w1", "path": "", "cfg": cfg}}
        plan = scenario_mod.Basic().plan(workload)
        scenario_mod.Basic().prepare(_ctx(["n1", "n2"]), plan)
        assert plan["workers"] == ["n2"], engine
    for node in (None, "nope"):
        cfg = _basic()
        if node is None:
            cfg.pop("client_node", None)
        else:
            cfg["client_node"] = node
        workload = {"engine": "python", "scenario": "basic", "deploy": "ssh",
                    "workload": {"name": "w1", "path": "", "cfg": cfg}}
        plan = scenario_mod.Basic().plan(workload)
        with pytest.raises(sb.ScenarioError, match="client_node"):
            scenario_mod.Basic().prepare(_ctx(["n1", "n2"]), plan)


def test_basic_k8s_ignores_client_node():
    """k8s 模式忽略 client_node（合法性与取值均不校验）。"""
    cfg = _basic(client_node="not-a-node")
    workload = {"engine": "python", "scenario": "basic", "deploy": "k8s",
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    plan = scenario_mod.Basic().plan(workload)
    ctx = _ctx(["n1", "n2"], controller=True, deploy="k8s")
    scenario_mod.Basic().prepare(ctx, plan)
    assert plan["workers"] == ["n1", "n2"]   # 未被 client_node 收窄


def test_webui_validate_basic_unified_shape():
    from webui.backend.routers import configs as cfg_router
    path = os.path.join(ROOT, "configs", "kvtest", "basic",
                        "smoke", "put.json")
    content = open(path, encoding="utf-8").read()
    assert cfg_router.validate_config_content(path, content) == []
    bad = json.dumps({
        "operation": "put", "data_size": ["8KB"],
        "writer": {"count_per_node": 1},
        "params": [{"num_clients": 1, "num_threads": 1}]})
    errs = cfg_router.validate_config_content(path, bad)
    assert any("writer" in e for e in errs), errs
