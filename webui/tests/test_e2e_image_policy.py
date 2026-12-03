#!/usr/bin/env python3
"""E2E 镜像策略：只允许 ``<name>:latest``（构建流水线只保证 latest 最新）。

事故 20261203：E2E 取运行中 pod 的旧 tag（202611261740.c12ff76d），而节点
上的 latest 已是 202612030938.68a4f9c94，集群与 bench client 都跑旧构建。
"""
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "webui", "tests"))

from e2e import image_policy  # noqa: E402

NAME = "mooncake-runtime-w00921547"


def test_latest_image_accepts_latest_tag():
    assert image_policy.latest_image(NAME + ":latest") == NAME + ":latest"
    assert image_policy.latest_image("  " + NAME + ":latest  ") == \
        NAME + ":latest"


@pytest.mark.parametrize("bad", [
    NAME + ":202611261740.c12ff76d",    # 日期 tag：旧构建，必须拒绝
    "local/stub:dev",                   # 示例占位
    NAME + ":stub",
    NAME,                               # 无 tag
    "",
    "  ",
])
def test_latest_image_rejects_non_latest(bad):
    with pytest.raises(RuntimeError):
        image_policy.latest_image(bad)


def _write_cluster(tmp_path, image):
    p = tmp_path / "cluster.json"
    p.write_text(json.dumps({"k8s": {"image": image}}), encoding="utf-8")
    return str(p)


def test_target_image_reads_deployment_config(tmp_path):
    p = _write_cluster(tmp_path, NAME + ":latest")
    assert image_policy.target_image(p) == NAME + ":latest"


def test_target_image_rejects_dated_tag(tmp_path):
    p = _write_cluster(tmp_path, NAME + ":202611261740.c12ff76d")
    with pytest.raises(RuntimeError):
        image_policy.target_image(p)


def test_target_image_missing_or_stub_config(tmp_path):
    with pytest.raises(RuntimeError):
        image_policy.target_image(str(tmp_path / "absent.json"))
    p = _write_cluster(tmp_path, "local/stub:dev")
    with pytest.raises(RuntimeError):
        image_policy.target_image(p)


def test_snapshot_image_reads_run_frozen_cluster(tmp_path):
    snap = tmp_path / image_policy.SNAPSHOT_CLUSTER
    snap.parent.mkdir(parents=True)
    snap.write_text(json.dumps({"k8s": {"image": NAME + ":latest"}}),
                    encoding="utf-8")
    assert image_policy.snapshot_image(str(tmp_path)) == NAME + ":latest"
    snap.write_text(json.dumps({"k8s": {"image": NAME + ":202611261740.x"}}),
                    encoding="utf-8")
    with pytest.raises(RuntimeError):
        image_policy.snapshot_image(str(tmp_path))


def test_controller_info_reads_cluster_config(tmp_path, monkeypatch):
    monkeypatch.delenv("MC_E2E_SSH_KEY", raising=False)
    p = tmp_path / "cluster.json"
    p.write_text(json.dumps({"controller": {"ip": "10.0.0.9",
                                            "ssh_key": "/k/id"}}),
                 encoding="utf-8")
    assert image_policy.controller_info(str(p)) == ("10.0.0.9", "/k/id")
    monkeypatch.setenv("MC_E2E_SSH_KEY", "/override")
    assert image_policy.controller_info(str(p))[1] == "/override"
    monkeypatch.setenv("MC_E2E_CONTROLLER", "10.9.9.9")
    assert image_policy.controller_info(str(p))[0] == "10.9.9.9"
    p.write_text(json.dumps({"k8s": {"image": NAME + ":latest"}}),
                 encoding="utf-8")
    monkeypatch.delenv("MC_E2E_CONTROLLER", raising=False)
    with pytest.raises(RuntimeError):
        image_policy.controller_info(str(p))
