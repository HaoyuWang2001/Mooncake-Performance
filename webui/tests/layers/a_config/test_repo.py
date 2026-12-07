#!/usr/bin/env python3
"""L1 / E-482：真仓库配置回归——全部入库配置经唯一入口可加载、身份=路径。"""
import glob
import os

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))))
REPO_CONFIGS = os.path.join(ROOT, "configs")


def _repo_specs(tmp_path, engine):
    specs = surface.load_run_specs(
        ["--ssh", *fixtures.make_channels(tmp_path),
         "--config-dir", os.path.join(REPO_CONFIGS, engine)])
    assert specs["specs"]
    return specs["specs"]


def test_all_repo_scenario_configs_load(tmp_path):
    total = 0
    for engine in ("python", "kvtest"):
        for spec in _repo_specs(tmp_path, engine):
            assert spec["engine"] in ("python", "kvtest")
            assert spec["scenario"] in ("basic", "pipeline")
            total += 1
    assert total >= 20, total      # 配置大幅减少需要显式同步本断言


def test_repo_config_path_matches_identity(tmp_path):
    for engine in ("python", "kvtest"):
        for spec in _repo_specs(tmp_path, engine):
            parts = os.path.relpath(
                spec["workload"]["path"], REPO_CONFIGS).split(os.sep)
            assert (spec["engine"], spec["scenario"]) == (parts[0], parts[1]), \
                spec["workload"]["path"]


def test_repo_fragments_are_rejected_directly(tmp_path):
    frags = glob.glob(os.path.join(REPO_CONFIGS, "**", "_configs.json"),
                      recursive=True)
    assert frags
    for frag in frags:
        with pytest.raises(surface.ConfigError,
                           match="shared-defaults fragment"):
            surface.load_run_specs(
                ["--ssh", *fixtures.make_channels(tmp_path),
                 "--config", frag])
