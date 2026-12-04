"""P2：引擎为显式键（python | kvtest），配置引擎中立（engines.<engine>）。

覆盖：
- resolve_engine：选择器/配置钉死必须一致，缺失即报错（无默认引擎）；
- apply_engine_block：只合并选中引擎块，其它块忽略（通道隔离）；
- 仓库配置：configs/kvtest 已溶解，场景只剩 basic/pipeline，kvtest 配置
  钉死 engine=kvtest 且位于 pipeline 负载目录；
- CLI --engine 与配置钉死冲突显式报错；
- 运行分派按 (engine, scenario, deploy) 唯一注册表选 runner，非法格拒绝。
"""
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import benchmark as bm
from moonperf.engines import base as eb


def test_engine_resolution_is_explicit():
    assert eb.resolve_engine("kvtest", None) == "kvtest"
    assert eb.resolve_engine(None, "python") == "python"
    assert eb.resolve_engine("python", "python") == "python"
    with pytest.raises(eb.EngineError) as exc:
        eb.resolve_engine("python", "kvtest")
    assert "--engine python" in str(exc.value)
    with pytest.raises(eb.EngineError) as exc:
        eb.resolve_engine(None, None)
    assert "engine is required" in str(exc.value)
    with pytest.raises(eb.EngineError):
        eb.resolve_engine("cuda", None)


def test_engine_block_channels_are_isolated():
    cfg = {"scenario": "pipeline", "duration": 30,
           "engines": {
               "python": {"duration": 10, "writer": {"num_threads": 2}},
               "kvtest": {"work_mode": "kvtest",
                          "kvtest": {"key_pool_size": 256}}}}
    out, ignored = eb.apply_engine_block(cfg, "kvtest")
    assert ignored == ("python",)
    assert "engines" not in out
    assert out["duration"] == 30                    # python 块未泄漏
    assert out["work_mode"] == "kvtest"
    assert out["kvtest"]["key_pool_size"] == 256
    # 同名字典深合并：选中块只覆盖自己的字段
    cfg2 = {"engines": {"python": {"writer": {"num_threads": 2,
                                              "port_base": 9101}}}}
    out2, _ = eb.apply_engine_block(cfg2, "python")
    assert out2["writer"] == {"num_threads": 2, "port_base": 9101}


def test_engine_block_requires_selected_section():
    cfg = {"engines": {"python": {"duration": 1}}}
    with pytest.raises(eb.EngineError) as exc:
        eb.apply_engine_block(cfg, "kvtest")
    assert "engines.kvtest" in str(exc.value)
    with pytest.raises(eb.EngineError):
        eb.apply_engine_block({"engines": {"cuda": {}}}, "python")


def _repo_configs():
    for cat in ("basic", "pipeline"):
        base = os.path.join(ROOT, "configs", cat)
        for dirpath, dirs, files in os.walk(base):
            dirs[:] = sorted(d for d in dirs if not d.startswith("_"))
            for name in sorted(files):
                if name.endswith(".json") and not name.startswith("_"):
                    yield cat, os.path.join(dirpath, name)


def test_repo_configs_are_engine_neutral_pipeline_or_basic():
    assert not os.path.isdir(os.path.join(ROOT, "configs", "kvtest")), \
        "configs/kvtest 应已溶解为 pipeline 负载 + engines.kvtest"
    seen = 0
    for cat, path in _repo_configs():
        cfg = bm.load_scenario_config(path)
        seen += 1
        rel = os.path.relpath(path, ROOT)
        assert cfg.get("scenario") in ("basic", "pipeline"), rel
        assert cfg.get("engine") in eb.ENGINE_NAMES, rel
        if cfg["engine"] == "kvtest":
            assert cfg["scenario"] == "pipeline", rel
            assert cfg.get("kvtest"), rel
        if cat == "basic":
            assert cfg["engine"] == "python", rel
    assert seen >= 10, "仓库配置扫描过少，疑似路径失效"


def test_cli_engine_must_agree_with_config_pin():
    path = os.path.join(ROOT, "configs", "pipeline", "kvtest",
                        "smoke", "kvtest_smoke.json")
    if not os.path.isfile(path):
        pytest.skip("仓库未包含 kvtest smoke 配置")
    cfg = bm.load_scenario_config(path)
    assert cfg["engine"] == "kvtest" and cfg["scenario"] == "pipeline"
    assert bm.load_scenario_config(path, engine="kvtest")["engine"] == "kvtest"
    with pytest.raises(eb.EngineError):
        bm.load_scenario_config(path, engine="python")


def test_dispatch_uses_engine_and_rejects_unsupported_cell():
    assert bm._scenario_runner("python", "pipeline") is bm.run_pipeline_scenario
    assert bm._scenario_runner("kvtest", "pipeline") is bm.run_kvtest_scenario
    assert bm._scenario_runner("python", "basic") is bm.run_basic_scenario
    with pytest.raises(RuntimeError) as exc:
        bm._scenario_runner("kvtest", "basic", "ssh")
    assert "unsupported" in str(exc.value).lower()
    with pytest.raises(RuntimeError):
        bm._scenario_runner("python", "unknown")


def test_engine_adapter_owns_kvtest_artifacts_and_instance_config():
    from moonperf.engines.kvtest import config as kc
    assert bm.KVTEST_WRITER_OPS is kc.WRITER_OPS
    assert bm.KVTEST_READER_OPS is kc.READER_OPS
    assert bm._kvtest_writer_operation({"writer": {"operation": "put_batch"}}) \
        == "put_batch"
    assert bm._kvtest_artifact_base("cfg", 1, 9101, "8MB") == \
        kc.artifact_base("cfg", 1, 9101, "8MB")
    assert bm._kvtest_artifact_prefix("cfg").startswith("kv")


def test_build_instance_config_delegates_to_engine(monkeypatch):
    from moonperf.engines.kvtest import config as kc
    seen = {}

    def fake(cfg, globals_cfg, plan, entry, role, ds_label, key_pool,
             all_instances, targets, key_namespace=None):
        seen.update(targets=targets, role=role, ns=key_namespace)
        return {"built": True}

    monkeypatch.setattr(kc, "build_instance_config", fake)
    monkeypatch.setattr(bm, "_kvtest_store_targets",
                        lambda g, c: ("meta", "master"))
    out = bm.build_kvtest_instance_config(
        {"protocol": "tcp"}, {}, {}, {"writer_threads": 1},
        {"iid": 0, "port": 9101, "_out_dir": "/o"}, "writer", "8MB", 10, [],
        key_namespace="rank")
    assert out == {"built": True}
    assert seen == {"targets": ("meta", "master"), "role": "writer",
                    "ns": "rank"}
