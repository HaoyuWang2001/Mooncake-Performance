#!/usr/bin/env python3
"""L1 / E-479：workload 语义（经唯一入口）。

祖先钉身份、给默认；叶子声明负载、做覆盖；列表整体替换、dict 递归合并；
外部配置零继承；错误统一 ConfigError。
"""
import os

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def _cfg(specs):
    return specs["specs"][0]["workload"]["cfg"]


def _cfg_body(specs):
    """cfg 去掉来源元数据（__cfg_path__ 由 A 注入，不进语义断言）。"""
    cfg = dict(_cfg(specs))
    cfg.pop("__cfg_path__", None)
    return cfg


def _external(tmp_path, obj):
    return fixtures.write_json(
        os.path.join(str(tmp_path), "external.json"), obj)


def test_ancestor_chain_deep_merges_outer_to_inner(inherit):
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["basic_leaf"]))
    assert _cfg_body(specs) == fixtures.TREE_EXPECTED
    assert _cfg(specs)["__cfg_path__"] == inherit["basic_leaf"]


def test_nested_fragment_levels_apply_in_order(inherit):
    cfg = _cfg(surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["pipeline_leaf"])))
    assert cfg["batch_size"] == 2        # rank 级覆盖 pipeline 级
    assert cfg["work_mode"] == "pulse"   # 叶子覆盖 rank 级
    assert cfg["scenario"] == "pipeline"
    assert cfg["engine"] == "python"


def test_external_config_has_no_inheritance(inherit, tmp_path):
    path = _external(tmp_path, {"engine": "python", "scenario": "basic",
                                "marker": 1})
    cfg = _cfg_body(surface.load_run_specs(fixtures.argv(
        inherit["root"], config=path)))
    assert cfg == {"engine": "python", "scenario": "basic", "marker": 1}


def test_missing_fragment_levels_are_skipped(tmp_path, monkeypatch):
    tree = fixtures.make_tree(tmp_path, root_fragment=False)
    monkeypatch.setenv("MC_CONFIGS_INHERIT_ROOT", tree["root"])
    cfg = _cfg(surface.load_run_specs(fixtures.argv(
        tree["root"], config=tree["basic_leaf"])))
    assert "root_only" not in cfg
    assert (cfg["engine"], cfg["scenario"]) == ("python", "basic")


def test_fragment_itself_is_not_runnable(inherit):
    frag = os.path.join(inherit["root"], "python", "basic", "_configs.json")
    with pytest.raises(surface.ConfigError, match="shared-defaults fragment"):
        surface.load_run_specs(fixtures.argv(inherit["root"], config=frag))


def test_engine_and_scenario_pinned_from_ancestors(inherit):
    cfg = _cfg(surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["kvtest_leaf"])))
    assert (cfg["engine"], cfg["scenario"]) == ("kvtest", "basic")


def test_cli_engine_must_agree_with_pin(inherit):
    with pytest.raises(surface.ConfigError, match="engine conflict"):
        surface.load_run_specs(fixtures.argv(
            inherit["root"], config=inherit["basic_leaf"], engine="kvtest"))


def test_cli_engine_agrees_with_pin(inherit):
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["basic_leaf"], engine="python"))
    assert specs["specs"][0]["engine"] == "python"


def test_external_config_requires_explicit_engine(tmp_path):
    path = _external(tmp_path, {"scenario": "basic"})
    with pytest.raises(surface.ConfigError, match="engine is required"):
        surface.load_run_specs(["--ssh", *fixtures.make_channels(tmp_path),
                                "--config", path])


def test_unknown_engine_name_rejected(tmp_path):
    path = _external(tmp_path, {"engine": "cpp", "scenario": "basic"})
    with pytest.raises(surface.ConfigError, match="unknown engine"):
        surface.load_run_specs(["--ssh", *fixtures.make_channels(tmp_path),
                                "--config", path])


@pytest.mark.parametrize("scenario", ["rank", None])
def test_unknown_or_missing_scenario_rejected(tmp_path, scenario):
    path = _external(tmp_path, {"engine": "python", "scenario": scenario})
    with pytest.raises(surface.ConfigError,
                       match="scenario must be basic\\|pipeline"):
        surface.load_run_specs(["--ssh", *fixtures.make_channels(tmp_path),
                                "--config", path])


def test_path_engine_mismatch_rejected(inherit):
    path = fixtures.write_json(
        os.path.join(inherit["root"], "python", "basic",
                     "mismatch_engine.json"),
        {"engine": "kvtest"})
    with pytest.raises(surface.ConfigError, match="path pins engine="):
        surface.load_run_specs(fixtures.argv(inherit["root"], config=path))


def test_path_scenario_mismatch_rejected(inherit):
    path = fixtures.write_json(
        os.path.join(inherit["root"], "python", "basic",
                     "mismatch_scenario.json"),
        {"scenario": "pipeline"})
    with pytest.raises(surface.ConfigError, match="path pins scenario="):
        surface.load_run_specs(fixtures.argv(inherit["root"], config=path))
