#!/usr/bin/env python3
"""L1 / E-481：配置收集经唯一入口（--config-dir 展开）——递归、排除、排序。"""
import os

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def _valid(path):
    return fixtures.write_json(
        path, {"engine": "python", "scenario": "basic"})


def _paths(tmp_path, directory):
    specs = surface.load_run_specs(
        ["--ssh", *fixtures.make_channels(tmp_path),
         "--config-dir", directory])
    return [s["workload"]["path"] for s in specs["specs"]]


def test_collect_skips_underscore_files(tmp_path):
    d = str(tmp_path / "c")
    fixtures.write_json(os.path.join(d, "_configs.json"), {})
    fixtures.write_json(os.path.join(d, "_frag.json"), {})
    normal = _valid(os.path.join(d, "normal.json"))
    assert _paths(tmp_path, d) == [normal]


def test_collect_skips_underscore_directories(tmp_path):
    d = str(tmp_path / "c")
    _valid(os.path.join(d, "_k8s", "x.json"))
    _valid(os.path.join(d, "_ssh", "y.json"))
    demo = _valid(os.path.join(d, "demo", "z.json"))
    assert _paths(tmp_path, d) == [demo]


def test_collect_recurses_and_sorts(tmp_path):
    d = str(tmp_path / "c")
    a1 = _valid(os.path.join(d, "a", "1.json"))
    a2 = _valid(os.path.join(d, "a", "2.json"))
    b3 = _valid(os.path.join(d, "b", "nested", "3.json"))
    assert _paths(tmp_path, d) == [a1, a2, b3]


def test_collect_ignores_non_json(tmp_path):
    d = str(tmp_path / "c")
    os.makedirs(d)
    (tmp_path / "c" / "notes.txt").write_text("x", encoding="utf-8")
    (tmp_path / "c" / "conf.yaml").write_text("x: 1", encoding="utf-8")
    valid = _valid(os.path.join(d, "z.json"))
    assert _paths(tmp_path, d) == [valid]
