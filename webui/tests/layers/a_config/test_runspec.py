#!/usr/bin/env python3
"""L1 / E-478：RunSpec——A 层的唯一产物（冻结契约、无损 flags、sweep）。

契约：argv + 全部配置文件的原始内容 → 一个只读字典；编排层只消费它。
"""
import copy
import os
from types import SimpleNamespace

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def test_run_specs_shape_and_self_containment(tree):
    specs = surface.load_run_specs(fixtures.argv(
        tree["root"], config=tree["basic_leaf"]),
        configs_root=tree["root"])
    assert specs["deploy"] == "ssh"
    assert set(specs) >= {"flags", "channels", "deploy", "specs"}
    ch = specs["channels"]
    assert ch["cluster"] == fixtures.CHANNELS["cluster"]
    assert ch["global"] == fixtures.CHANNELS["global"]
    assert ch["profile"] == fixtures.CHANNELS["profile"]
    assert len(specs["specs"]) == 1
    spec = specs["specs"][0]
    assert (spec["engine"], spec["scenario"], spec["deploy"]) == (
        "python", "basic", "ssh")
    assert spec["workload"]["path"] == tree["basic_leaf"]
    assert spec["workload"]["name"] == "leaf"
    assert spec["workload"]["cfg"] == fixtures.TREE_EXPECTED
    # 自足：每个 spec 直接引用共享区（只读契约）
    assert spec["cluster"] is ch["cluster"]
    assert spec["global"] is ch["global"]
    assert spec["profile"] is ch["profile"]
    assert spec["flags"] is specs["flags"]


def test_flags_are_lossless(tree):
    argv = fixtures.argv(tree["root"], config=tree["basic_leaf"])
    args, _ = surface.parse_arguments(argv)
    specs = surface.load_run_specs(argv, configs_root=tree["root"])
    assert specs["flags"] == vars(args)
    # 无损往返：旧命名空间可由 flags 机械重建（B 侧缝的数学保证）
    assert vars(SimpleNamespace(**specs["flags"])) == vars(args)


def test_sweep_order_and_axes(tree):
    pipeline_dir = os.path.join(tree["root"], "python", "pipeline")
    specs = surface.load_run_specs(fixtures.argv(
        tree["root"], config_dir=pipeline_dir, config=tree["basic_leaf"]),
        configs_root=tree["root"])
    got = [(s["workload"]["path"], s["scenario"]) for s in specs["specs"]]
    assert got == [(tree["pipeline_leaf"], "pipeline"),
                   (tree["basic_leaf"], "basic")]


def test_two_loads_are_deterministic(tree):
    argv = fixtures.argv(tree["root"], config=tree["basic_leaf"])
    first = surface.load_run_specs(argv, configs_root=tree["root"])
    second = surface.load_run_specs(argv, configs_root=tree["root"])
    assert first == second


def test_spec_is_isolated_from_downstream_mutation(tree):
    specs = surface.load_run_specs(fixtures.argv(
        tree["root"], config=tree["basic_leaf"]),
        configs_root=tree["root"])
    before = copy.deepcopy(specs["specs"][0]["workload"]["cfg"])
    downstream = copy.deepcopy(specs["specs"][0]["workload"]["cfg"])
    downstream["_deploy"] = "k8s"        # B 续写的运行期键
    downstream["runtime_only"] = 1
    assert specs["specs"][0]["workload"]["cfg"] == before


def test_rebuild_mode_has_no_specs_or_channels():
    specs = surface.load_run_specs(["--rebuild-report", "20260101-0000"])
    assert specs["specs"] == []
    assert specs["channels"] == {"cluster": None, "global": None,
                                 "profile": None}


def test_cleanup_standalone_has_channels_but_no_specs(tree):
    specs = surface.load_run_specs(
        ["--ssh", "--clean-up", *fixtures.channel_args(tree["root"])])
    assert specs["specs"] == []
    assert specs["channels"]["cluster"] == fixtures.CHANNELS["cluster"]


def test_workload_error_is_fail_fast(tree):
    bad = fixtures.write_json(
        os.path.join(tree["root"], "python", "basic", "bad.json"),
        {"scenario": "rank"})
    with pytest.raises(RuntimeError, match="scenario must be basic\\|pipeline"):
        surface.load_run_specs(fixtures.argv(tree["root"], config=bad),
                               configs_root=tree["root"])
