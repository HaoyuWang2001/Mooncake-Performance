#!/usr/bin/env python3
"""L1 / E-481：配置收集——递归、下划线排除、排序（A 层语义保持）。"""
import os

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def test_collect_skips_underscore_files(tmp_path):
    d = str(tmp_path)
    fixtures.write_json(os.path.join(d, "_configs.json"), {})
    fixtures.write_json(os.path.join(d, "_frag.json"), {})
    normal = fixtures.write_json(os.path.join(d, "normal.json"), {})
    assert surface.collect_config_files(d) == [normal]


def test_collect_skips_underscore_directories(tmp_path):
    d = str(tmp_path)
    fixtures.write_json(os.path.join(d, "_k8s", "cluster.json"), {})
    fixtures.write_json(os.path.join(d, "_ssh", "global.json"), {})
    demo = fixtures.write_json(os.path.join(d, "demo", "x.json"), {})
    assert surface.collect_config_files(d) == [demo]


def test_collect_recurses_and_sorts(tmp_path):
    d = str(tmp_path)
    a1 = fixtures.write_json(os.path.join(d, "a", "1.json"), {})
    a2 = fixtures.write_json(os.path.join(d, "a", "2.json"), {})
    b3 = fixtures.write_json(os.path.join(d, "b", "nested", "3.json"), {})
    assert surface.collect_config_files(d) == [a1, a2, b3]


def test_collect_ignores_non_json(tmp_path):
    d = str(tmp_path)
    (tmp_path / "notes.txt").write_text("x", encoding="utf-8")
    (tmp_path / "conf.yaml").write_text("x: 1", encoding="utf-8")
    assert surface.collect_config_files(d) == []
