#!/usr/bin/env python3
"""A 层 duration：时长字符串（30s/10min/1.5h）归一化为秒，数字完全兼容。

原则沿用 parse_size_bytes 的字符串先例：`duration` / `warmup.duration` 在
配置加载唯一入口（load_run_specs → _workload._load）归一化成秒数，下游
所有消费点继续拿数字。非法格式显式报错（ConfigError），不静默回退。
"""
import os

import pytest

from layers.a_config import fixtures, surface
from utils import parse_duration_seconds

pytestmark = pytest.mark.layer


def _cfg(specs):
    return specs["specs"][0]["workload"]["cfg"]


def test_parse_duration_accepts_unit_strings():
    assert parse_duration_seconds("30s") == 30
    assert parse_duration_seconds("30sec") == 30
    assert parse_duration_seconds("10m") == 600
    assert parse_duration_seconds("10min") == 600
    assert parse_duration_seconds("1.5h") == 5400
    assert parse_duration_seconds("2.5s") == 2.5
    assert parse_duration_seconds(" 10 min ") == 600
    assert parse_duration_seconds("0s") == 0


def test_parse_duration_keeps_numbers():
    assert parse_duration_seconds(30) == 30
    assert parse_duration_seconds(0) == 0
    assert parse_duration_seconds(2.5) == 2.5
    assert parse_duration_seconds("30") == 30
    assert isinstance(parse_duration_seconds("10min"), int)
    assert isinstance(parse_duration_seconds(30), int)


@pytest.mark.parametrize("bad", ["500ms", "1h30m", "-5s", "abc", "", True,
                                 "-10", None])
def test_parse_duration_rejects_invalid(bad):
    with pytest.raises(RuntimeError):
        parse_duration_seconds(bad)


def test_duration_string_normalized_in_config(tmp_path):
    root = fixtures.make_tree(tmp_path)["root"]
    path = fixtures.write_json(
        os.path.join(str(tmp_path), "external.json"),
        {"engine": "python", "scenario": "basic", "duration": "10min",
         "warmup": {"duration": "1.5h"}})
    cfg = _cfg(surface.load_run_specs(fixtures.argv(root, config=path)))
    assert cfg["duration"] == 600
    assert cfg["warmup"]["duration"] == 5400


def test_duration_string_inheritance_chain_and_override(inherit):
    # 祖先片段给 "10min"/"1min"，叶子覆盖为 "30s" → 归一化后 30 / 60
    base = os.path.join(inherit["root"], "python", "basic", "_configs.json")
    fixtures.write_json(base, {"scenario": "basic",
                               "duration": "10min",
                               "warmup": {"duration": "1min"}})
    leaf = fixtures.write_json(
        os.path.join(inherit["root"], "python", "basic", "demo", "dur.json"),
        {"duration": "30s"})
    cfg = _cfg(surface.load_run_specs(fixtures.argv(
        inherit["root"], config=leaf)))
    assert cfg["duration"] == 30
    assert cfg["warmup"]["duration"] == 60


def test_duration_invalid_string_raises_config_error(tmp_path):
    root = fixtures.make_tree(tmp_path)["root"]
    path = fixtures.write_json(
        os.path.join(str(tmp_path), "external.json"),
        {"engine": "python", "scenario": "basic", "duration": "500ms"})
    with pytest.raises(surface.ConfigError) as exc:
        surface.load_run_specs(fixtures.argv(root, config=path))
    assert "invalid duration" in str(exc.value)


def test_kvtest_basic_duration_string_flows_to_instance_config(tmp_path):
    from moonperf.engines.kvtest import config as kvcfg
    root = fixtures.make_tree(tmp_path)["root"]
    path = fixtures.write_json(
        os.path.join(str(tmp_path), "external.json"),
        {"engine": "kvtest", "scenario": "basic", "protocol": "tcp",
         "operation": "put", "duration": "30s",
         "warmup": {"duration": "1min"}})
    cfg = _cfg(surface.load_run_specs(fixtures.argv(root, config=path)))
    entry = {"iid": 0, "port": 12345, "_out_dir": "/tmp/x"}
    inst = kvcfg.build_basic_instance_config(
        cfg, {}, entry, "writer", "8KB", 0, 1000, 1,
        ("http://meta", "127.0.0.1:50051"))
    assert inst["duration"] == 30.0
    assert inst["warmup_duration"] == 60.0
