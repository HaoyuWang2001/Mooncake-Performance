#!/usr/bin/env python3
"""L1 / E-482：真仓库配置回归——全部入库场景配置可加载且身份=路径。"""
import glob
import os

import pytest

from layers.a_config import surface

pytestmark = pytest.mark.layer


def _repo_paths():
    paths = []
    for engine in ("python", "kvtest"):
        paths += surface.collect_config_files(
            os.path.join(surface.CONFIGS_DIR, engine))
    return paths


def test_all_repo_scenario_configs_load():
    paths = _repo_paths()
    assert len(paths) >= 20, paths      # 配置大幅减少需要显式同步本断言
    for path in paths:
        cfg = surface.load_scenario_config(path)
        assert cfg["engine"] in ("python", "kvtest"), path
        assert cfg["scenario"] in ("basic", "pipeline"), path


def test_repo_config_path_matches_identity():
    for path in _repo_paths():
        cfg = surface.load_scenario_config(path)
        parts = os.path.relpath(path, surface.CONFIGS_DIR).split(os.sep)
        assert (cfg["engine"], cfg["scenario"]) == (parts[0], parts[1]), path


def test_repo_fragments_are_rejected_directly():
    frags = glob.glob(
        os.path.join(surface.CONFIGS_DIR, "**", "_configs.json"),
        recursive=True)
    assert frags
    for frag in frags:
        with pytest.raises(RuntimeError, match="shared-defaults fragment"):
            surface.load_scenario_config(frag)
