#!/usr/bin/env python3
"""L1 / E-480：CLI 解析经唯一入口——deploy 显式、通道缺省、路径收集、错误面。"""
import os

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def test_deploy_is_explicit(inherit):
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["basic_leaf"]))
    assert specs["deploy"] == "ssh"
    assert specs["flags"]["deploy"] == "ssh"
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config=inherit["basic_leaf"], deploy="--k8s"))
    assert specs["deploy"] == "k8s"


def test_deploy_channel_defaults():
    # rebuild 模式不加载通道，但 flags 仍体现缺省解析结果
    flags = surface.load_run_specs(
        ["--rebuild-report", "20260101-0000"])["flags"]
    assert flags["deploy"] == "ssh"
    assert flags["deploy_dir"].endswith(os.path.join("configs", "_ssh"))
    assert flags["cluster"].endswith(os.path.join("_ssh", "cluster.json"))
    assert flags["global_cfg"].endswith(os.path.join("_ssh", "global.json"))
    # rebuild 模式不定 profile（本地重建不需要）
    k8s = surface.load_run_specs(
        ["--k8s", "--rebuild-report", "20260101-0000"])
    assert k8s["deploy"] == "k8s"
    assert k8s["flags"]["cluster"].endswith(
        os.path.join("_k8s", "cluster.json"))


def test_ssh_and_k8s_are_mutually_exclusive(inherit):
    with pytest.raises(surface.ConfigError, match="mutually exclusive"):
        surface.load_run_specs(
            ["--ssh", "--k8s", *fixtures.channel_args(inherit["root"]),
             "--config", inherit["basic_leaf"]])


def test_png_requires_pull_raw_logs(inherit):
    with pytest.raises(surface.ConfigError, match="png"):
        surface.load_run_specs(fixtures.argv(
            inherit["root"], config=inherit["basic_leaf"],
            extra=["--png"]))


def test_config_dir_expands_before_config_files(inherit):
    pipeline_dir = os.path.join(inherit["root"], "python", "pipeline")
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], config_dir=pipeline_dir,
        config=inherit["basic_leaf"]))
    assert [s["workload"]["path"] for s in specs["specs"]] == [
        inherit["pipeline_leaf"], inherit["basic_leaf"]]


def test_missing_channel_file_raises(tmp_path):
    with pytest.raises(surface.ConfigError, match="cluster config not found"):
        surface.load_run_specs(
            ["--ssh", "--cluster", "/nonexistent/cluster.json",
             "--global", "/nonexistent/global.json"])


def test_missing_config_file_raises(inherit):
    with pytest.raises(surface.ConfigError, match="config not found"):
        surface.load_run_specs(fixtures.argv(
            inherit["root"], config="/nonexistent/cfg.json"))


def test_config_dir_missing_raises(inherit):
    with pytest.raises(surface.ConfigError, match="config dir not found"):
        surface.load_run_specs(fixtures.argv(
            inherit["root"], config_dir="/nonexistent/dir"))


def test_clean_up_standalone_needs_no_configs(inherit):
    specs = surface.load_run_specs(fixtures.argv(
        inherit["root"], extra=["--clean-up"]))
    assert specs["specs"] == []
    assert specs["flags"]["clean_up"] is True


def test_rebuild_needs_no_channels():
    specs = surface.load_run_specs(["--rebuild-report", "20260101-0000"])
    assert specs["specs"] == []
    assert specs["flags"]["rebuild_report"] == "20260101-0000"


def test_engine_flag_rejects_unknown(inherit):
    with pytest.raises(surface.ConfigError, match="invalid choice"):
        surface.load_run_specs(fixtures.argv(
            inherit["root"], config=inherit["basic_leaf"], engine="cpp"))
