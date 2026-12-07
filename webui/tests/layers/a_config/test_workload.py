#!/usr/bin/env python3
"""L1 / E-479：workload 配置——祖先链深合并与身份钉死。

A 层搬迁后语义不变：祖先钉身份、给默认；叶子声明负载、做覆盖；
列表整体替换、dict 递归合并；外部配置零继承。
"""
import os

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def _external(tmp_path, obj):
    return fixtures.write_json(
        os.path.join(str(tmp_path), "external.json"), obj)


def test_ancestor_chain_deep_merges_outer_to_inner(tree):
    cfg = surface.load_scenario_config(tree["basic_leaf"],
                                       configs_root=tree["root"])
    assert cfg == fixtures.TREE_EXPECTED


def test_nested_fragment_levels_apply_in_order(tree):
    cfg = surface.load_scenario_config(tree["pipeline_leaf"],
                                       configs_root=tree["root"])
    assert cfg["batch_size"] == 2        # rank 级覆盖 pipeline 级
    assert cfg["work_mode"] == "pulse"   # 叶子覆盖 rank 级
    assert cfg["scenario"] == "pipeline"
    assert cfg["engine"] == "python"


def test_external_config_has_no_inheritance(tmp_path):
    path = _external(tmp_path, {"engine": "python", "scenario": "basic",
                                "marker": 1})
    cfg = surface.load_scenario_config(path)
    assert cfg == {"engine": "python", "scenario": "basic", "marker": 1}


def test_missing_fragment_levels_are_skipped(tmp_path):
    tree = fixtures.make_tree(tmp_path, root_fragment=False)
    cfg = surface.load_scenario_config(tree["basic_leaf"],
                                       configs_root=tree["root"])
    assert "root_only" not in cfg
    assert (cfg["engine"], cfg["scenario"]) == ("python", "basic")


def test_fragment_itself_is_not_runnable(tree):
    frag = os.path.join(tree["root"], "python", "basic", "_configs.json")
    with pytest.raises(RuntimeError, match="shared-defaults fragment"):
        surface.load_scenario_config(frag, configs_root=tree["root"])


def test_engine_and_scenario_pinned_from_ancestors(tree):
    cfg = surface.load_scenario_config(tree["kvtest_leaf"],
                                       configs_root=tree["root"])
    assert (cfg["engine"], cfg["scenario"]) == ("kvtest", "basic")


def test_cli_engine_must_agree_with_pin(tree):
    with pytest.raises(RuntimeError, match="engine conflict"):
        surface.load_scenario_config(tree["basic_leaf"],
                                     configs_root=tree["root"],
                                     engine="kvtest")


def test_cli_engine_agrees_with_pin(tree):
    cfg = surface.load_scenario_config(tree["basic_leaf"],
                                       configs_root=tree["root"],
                                       engine="python")
    assert cfg["engine"] == "python"


def test_external_config_requires_explicit_engine(tmp_path):
    path = _external(tmp_path, {"scenario": "basic"})
    with pytest.raises(RuntimeError, match="engine is required"):
        surface.load_scenario_config(path)


def test_unknown_engine_name_rejected(tmp_path):
    path = _external(tmp_path, {"engine": "cpp", "scenario": "basic"})
    with pytest.raises(RuntimeError, match="unknown engine"):
        surface.load_scenario_config(path)


@pytest.mark.parametrize("scenario", ["rank", None])
def test_unknown_or_missing_scenario_rejected(tmp_path, scenario):
    path = _external(tmp_path, {"engine": "python", "scenario": scenario})
    with pytest.raises(RuntimeError, match="scenario must be basic\\|pipeline"):
        surface.load_scenario_config(path)


def test_path_engine_mismatch_rejected(tree):
    path = fixtures.write_json(
        os.path.join(tree["root"], "python", "basic", "mismatch_engine.json"),
        {"engine": "kvtest"})
    with pytest.raises(RuntimeError, match="path pins engine="):
        surface.load_scenario_config(path, configs_root=tree["root"])


def test_path_scenario_mismatch_rejected(tree):
    path = fixtures.write_json(
        os.path.join(tree["root"], "python", "basic",
                     "mismatch_scenario.json"),
        {"scenario": "pipeline"})
    with pytest.raises(RuntimeError, match="path pins scenario="):
        surface.load_scenario_config(path, configs_root=tree["root"])
