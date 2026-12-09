#!/usr/bin/env python3
"""E-486：工作单元物化收口——k8s worker_specs 物化、脚本分发委托、就绪语义。"""
import pytest

from layers.c_run import fixtures, surface

pytestmark = pytest.mark.layer


def _k8s_cluster(**nodes):
    return {"_deploy": "k8s", "_controller": {"ip": "1.1.1.1"},
            "nodes": nodes or {}}


def test_k8s_ensure_workers_materializes_specs(monkeypatch):
    events = []
    monkeypatch.setattr(fixtures.k8s_workers_module, "ensure_configmap",
                        lambda *a, **k: events.append(("configmap",)))
    monkeypatch.setattr(fixtures.k8s_workers_module, "ensure_pod",
                        lambda *a, **k: events.append(("pod",)))
    monkeypatch.setattr(
        fixtures.k8s_workers_module, "ensure_deployment",
        lambda *a, **k: events.append(("deployment", a[3], a[4])))
    cluster = _k8s_cluster()
    plan = {"name": "put", "scenario_params": {}, "cluster_session": {},
            "worker_specs": [{"kind": "pod"},
                             {"kind": "deployment", "role": "writer",
                              "replicas": 3}]}
    fixtures.k8s_deployment_module.K8sDeployment(cluster).ensure_workers(
        cluster, plan, ts="T", cfg_name="put")
    assert events == [("configmap",), ("pod",),
                      ("deployment", "writer", 3)]


def test_k8s_ensure_workers_rejects_unknown_spec(monkeypatch):
    monkeypatch.setattr(fixtures.k8s_workers_module, "ensure_configmap",
                        lambda *a, **k: None)
    cluster = _k8s_cluster()
    plan = {"name": "put", "worker_specs": [{"kind": "daemonset"}]}
    with pytest.raises(surface.DeploymentError):
        fixtures.k8s_deployment_module.K8sDeployment(cluster).ensure_workers(
            cluster, plan, ts="T", cfg_name="put")


def test_k8s_ship_payloads_mkdirs_pod_log_dirs(monkeypatch):
    calls = []
    monkeypatch.setattr(
        fixtures.utils_module, "run_ssh",
        lambda ip, n, cmd, dry_run=False: calls.append(cmd))
    label = fixtures.k8s_lifecycle_module.k8s_run_label("T", "put")
    cluster = _k8s_cluster(**{
        "pod-a": {"kind": "k8s-pod", "_pod": "pod-a",
                  "_run_label": label, "ip": "10.0.0.1"},
        "n1": {"ip": "10.0.0.2"},
    })
    plan = {"remote_log_dir": "/r/logs/put"}
    fixtures.k8s_deployment_module.K8sDeployment(cluster).ship_payloads(
        cluster, plan, [], ts="T", cfg_name="put")
    assert calls == ["mkdir -p /r/logs/put"]


def test_k8s_wait_ready_noop():
    cluster = _k8s_cluster()
    assert fixtures.k8s_deployment_module.K8sDeployment(cluster).wait_ready(
        cluster, {"name": "put"}, timeout_s=1) is None


def test_ssh_ship_payloads_delegates_to_scripts(monkeypatch):
    seen = []
    monkeypatch.setattr(
        fixtures.ssh_scripts_module, "deploy_scripts",
        lambda cluster, plan, dry_run=False: seen.append((plan, dry_run)))
    cluster = {"_deploy": "ssh", "nodes": {"n1": {"ip": "10.0.0.1"}}}
    plan = {"name": "put", "workers": ["n1"]}
    fixtures.ssh_deployment_module.SSHDeployment(cluster).ship_payloads(
        cluster, plan, [], ts="T", cfg_name="put", dry_run=True)
    assert seen == [(plan, True)]
