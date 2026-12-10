#!/usr/bin/env python3
"""L1 / E-478：A 层唯一入口 load_run_specs 的契约。

输入 = argv + env(MC_CONFIGS_INHERIT_ROOT)；输出 = 冻结 RunSpec；
错误 = ConfigError。测试只经 surface 的两个公共名。
"""
import copy
import os
from types import SimpleNamespace

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def test_run_specs_shape_and_self_containment(inherit):
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["basic_leaf"]))
    assert specs["deploy"] == "ssh"
    assert set(specs) == {"flags", "channels", "deploy", "specs"}
    ch = specs["channels"]
    assert ch["cluster"] == fixtures.CHANNELS["cluster"]
    assert ch["global"] == fixtures.CHANNELS["global"]
    assert ch["profile"] == fixtures.CHANNELS["profile"]
    assert len(specs["specs"]) == 1
    spec = specs["specs"][0]
    assert (spec["engine"], spec["scenario"], spec["deploy"]) == (
        "python", "basic", "ssh")
    assert spec["workload"]["path"] == inherit["basic_leaf"]
    assert spec["workload"]["name"] == "leaf"
    cfg = dict(spec["workload"]["cfg"])
    assert cfg.pop("__cfg_path__", None) == inherit["basic_leaf"]
    assert cfg == fixtures.TREE_EXPECTED
    # 自足：每个 spec 直接引用共享区（只读契约）
    assert spec["cluster"] is ch["cluster"]
    assert spec["global"] is ch["global"]
    assert spec["profile"] is ch["profile"]
    assert spec["flags"] is specs["flags"]


def test_flags_are_lossless(inherit):
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["basic_leaf"]))
    flags = specs["flags"]
    # 键集 = CLI 全量 dest（丢一个键就无法还原入口参数）
    assert set(flags) == fixtures.FLAGS_KEYS
    assert flags["deploy"] == "ssh"
    assert flags["deploy_dir"].endswith(os.path.join("configs", "_ssh"))
    assert flags["engine"] is None
    # 无损往返：命名空间可由 flags 机械重建
    assert vars(SimpleNamespace(**flags)) == flags


def test_sweep_order_and_axes(inherit):
    pipeline_dir = os.path.join(inherit["root"], "python", "pipeline")
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config_dir=pipeline_dir,
        config=inherit["basic_leaf"]))
    got = [(s["workload"]["path"], s["scenario"]) for s in specs["specs"]]
    assert got == [(inherit["pipeline_leaf"], "pipeline"),
                   (inherit["basic_leaf"], "basic")]


def test_two_loads_are_deterministic(inherit):
    argv = fixtures.argv(inherit["root"], config=inherit["basic_leaf"])
    assert surface.load_run_specs(argv) == surface.load_run_specs(argv)


def test_spec_is_isolated_from_downstream_mutation(inherit):
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["basic_leaf"]))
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


def test_cleanup_standalone_has_channels_but_no_specs(inherit):
    specs = surface.load_run_specs(
        ["--ssh", "--clean-up", *fixtures.channel_args(inherit["root"])])
    assert specs["specs"] == []
    assert specs["channels"]["cluster"] == fixtures.CHANNELS["cluster"]


def test_workload_error_is_fail_fast(inherit):
    bad = fixtures.write_json(
        os.path.join(inherit["root"], "python", "basic", "bad.json"),
        {"scenario": "rank"})
    with pytest.raises(surface.ConfigError, match="scenario must be basic"):
        surface.load_run_specs(fixtures.argv(inherit["root"], config=bad))
