#!/usr/bin/env python3
"""L1 / E-480：CLI 解析归属 A 层——deploy/engine 显式键、通道缺省、路径收集。"""
import os

import pytest

from layers.a_config import fixtures, surface

pytestmark = pytest.mark.layer


def _defaults_tree(tmp_path):
    """configs/_ssh 三件套（用于缺省通道解析测试）。"""
    root = os.path.join(str(tmp_path), "configs")
    for name, payload in fixtures.CHANNELS.items():
        fixtures.write_json(os.path.join(root, "_ssh", name + ".json"),
                            payload)
    return root


def test_deploy_is_explicit(tmp_path):
    tree = fixtures.make_tree(tmp_path)
    args, _ = surface.parse_arguments(fixtures.argv(
        tree["root"], config=tree["basic_leaf"], deploy="--ssh"))
    assert args.deploy == "ssh"
    args, _ = surface.parse_arguments(fixtures.argv(
        tree["root"], config=tree["basic_leaf"], deploy="--k8s"))
    assert args.deploy == "k8s"


def test_deploy_channel_defaults(tmp_path):
    root = _defaults_tree(tmp_path)
    leaf = fixtures.write_json(
        os.path.join(root, "python", "basic", "x.json"),
        {"engine": "python", "scenario": "basic"})
    args, paths = surface.parse_arguments(
        ["--ssh", "--config", leaf], configs_dir=root)
    assert args.deploy_dir == os.path.join(root, "_ssh")
    assert args.cluster == os.path.join(root, "_ssh", "cluster.json")
    assert args.global_cfg == os.path.join(root, "_ssh", "global.json")
    assert args.profile == os.path.join(root, "_ssh", "profile.json")
    assert paths == [leaf]


def test_ssh_and_k8s_are_mutually_exclusive(tmp_path):
    tree = fixtures.make_tree(tmp_path)
    with pytest.raises(SystemExit):
        surface.parse_arguments(
            ["--ssh", "--k8s", *fixtures.channel_args(tree["root"]),
             "--config", tree["basic_leaf"]])


def test_png_requires_pull_raw_logs(tmp_path):
    tree = fixtures.make_tree(tmp_path)
    with pytest.raises(SystemExit):
        surface.parse_arguments(fixtures.argv(
            tree["root"], config=tree["basic_leaf"], extra=["--png"]))


def test_config_dir_expands_before_config_files(tree):
    pipeline_dir = os.path.join(tree["root"], "python", "pipeline")
    args, paths = surface.parse_arguments(fixtures.argv(
        tree["root"], config_dir=pipeline_dir, config=tree["basic_leaf"]))
    assert paths == [tree["pipeline_leaf"], tree["basic_leaf"]]


def test_missing_channel_file_exits(tmp_path):
    with pytest.raises(SystemExit):
        surface.parse_arguments(
            ["--ssh", "--cluster", "/nonexistent/cluster.json",
             "--global", "/nonexistent/global.json"])


def test_missing_config_file_exits(tree):
    with pytest.raises(SystemExit):
        surface.parse_arguments(fixtures.argv(
            tree["root"], config="/nonexistent/cfg.json"))


def test_config_dir_missing_exits(tree):
    with pytest.raises(SystemExit):
        surface.parse_arguments(fixtures.argv(
            tree["root"], config_dir="/nonexistent/dir"))


def test_clean_up_standalone_needs_no_configs(tree):
    args, paths = surface.parse_arguments(fixtures.argv(
        tree["root"], extra=["--clean-up"]))
    assert paths == []
    assert args.clean_up is True


def test_rebuild_needs_no_channels():
    args, paths = surface.parse_arguments(
        ["--rebuild-report", "20260101-0000"])
    assert paths == []
    assert args.rebuild_report == "20260101-0000"


def test_engine_flag_rejects_unknown(tmp_path):
    tree = fixtures.make_tree(tmp_path)
    with pytest.raises(SystemExit):
        surface.parse_arguments(fixtures.argv(
            tree["root"], config=tree["basic_leaf"], engine="cpp"))
