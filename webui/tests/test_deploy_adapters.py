"""P1：Deployment 端口与适配器（显式分派 + 生命周期委托 + 叶子函数内移）。"""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import benchmark as bm  # noqa: E402
from moonperf.deployments.base import DeploymentError, deployment_for  # noqa: E402
from moonperf.deployments.k8s import lifecycle  # noqa: E402
from moonperf.deployments.k8s.deployment import K8sDeployment  # noqa: E402
from moonperf.deployments.ssh.deployment import SSHDeployment  # noqa: E402


def test_factory_uses_explicit_deploy_key():
    assert isinstance(deployment_for({"_deploy": "k8s"}), K8sDeployment)
    assert isinstance(deployment_for({"_deploy": "ssh"}), SSHDeployment)
    for bad in ({}, {"_deploy": "vm"}, {"_deploy": ""}):
        with pytest.raises(DeploymentError):
            deployment_for(bad)


def test_k8s_prepare_run_delegates(monkeypatch):
    calls = []

    def rec(name):
        return lambda *a, **k: calls.append((name, k.get("dry_run")))

    for name in ("k8s_workspace_dirs", "k8s_prerun", "ensure_k8s_namespace"):
        monkeypatch.setattr(bm, name, rec(name))
    dep = deployment_for({"_deploy": "k8s"})
    dep.prepare_run({"_deploy": "k8s"}, ts="20260101-0000", dry_run=True)
    assert calls == [("k8s_workspace_dirs", True), ("k8s_prerun", True),
                     ("ensure_k8s_namespace", True)]


def test_ssh_prepare_run_is_noop_and_teardown_reaps(monkeypatch):
    calls = []
    monkeypatch.setattr(bm, "reap_state_entries", lambda c: calls.append("reap"))
    dep = deployment_for({"_deploy": "ssh"})
    dep.prepare_run({"_deploy": "ssh"}, ts="20260101-0000")
    dep.teardown({"_deploy": "ssh"}, trigger="stop")
    assert calls == ["reap"]


def test_k8s_settings_validation_and_defaults():
    assert lifecycle.k8s_settings({"k8s": {
        "namespace": "ns", "image": "img:latest",
        "controller_workspace": "/ws", "pod_workspace": "/pod",
    }})["host_log_root"] == "/var/lib/mooncake-bench"
    for missing in ("namespace", "image", "controller_workspace",
                    "pod_workspace"):
        cfg = {"namespace": "ns", "image": "i", "controller_workspace": "/a",
               "pod_workspace": "/b"}
        cfg.pop(missing)
        with pytest.raises(RuntimeError):
            lifecycle.k8s_settings({"k8s": cfg})


def test_labels_and_names_are_k8s_safe():
    assert lifecycle.k8s_run_label("20260101-0000", "a/b") == "20260101-0000-a-b"
    name = lifecycle.k8s_pod_name("20260101-0000", "A_b.c" * 30)
    assert len(name) <= 63 and name == name.lower()
    assert all(c.isalnum() or c == "-" for c in name)


def test_render_pod_yaml_uses_repo_template():
    cluster = {"k8s": {"namespace": "ns", "image": "img:latest",
                       "controller_workspace": "/ws", "pod_workspace": "/pod",
                       "host_log_root": "/hl"}}
    pod, label, text = lifecycle._render_pod_yaml(
        cluster, "20260101-0000", "cfg")
    assert "{{MC_" not in text
    assert pod and label
    assert "img:latest" in text


def test_fatal_event_lines_from_moved_constants():
    assert "CrashLoopBackOff" in lifecycle._K8S_FATAL_WAITING
    lines = ["normal x", "FailedScheduling: no nodes",
             "BackOff restarting"]
    assert lifecycle._k8s_fatal_event_lines(lines) == [
        "FailedScheduling: no nodes"]
