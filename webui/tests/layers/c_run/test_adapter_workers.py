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


def test_k8s_derive_worker_specs_from_processes():
    fn = fixtures.k8s_deployment_module._derive_worker_specs
    assert fn({"processes": [{"kind": "batch"}]}) == [{"kind": "pod"}]
    specs = fn({"processes": [
        {"role": "writer"}, {"role": "writer"}, {"role": "reader"}]})
    assert specs == [
        {"kind": "deployment", "role": "writer", "replicas": 2},
        {"kind": "deployment", "role": "reader", "replicas": 1}]


def test_k8s_binds_pods_to_process_nodes(monkeypatch):
    events = []
    monkeypatch.setattr(
        fixtures.k8s_workers_module, "deployment_pods",
        lambda cluster, run_label, role, dry_run=False: [
            "T-put-%s-000" % role, "T-put-%s-001" % role]
        if role == "writer" else ["T-put-%s-000" % role])
    monkeypatch.setattr(
        fixtures.k8s_workers_module, "register_pod",
        lambda cluster, pod, role, run_label, dry_run=False:
            events.append((pod, role)))
    cluster = _k8s_cluster()
    plan = {"processes": [
        {"role": "writer", "node": None}, {"role": "writer", "node": None},
        {"role": "reader", "node": None}]}
    fn = fixtures.k8s_deployment_module._bind_worker_pods
    fn(cluster, plan, "T", "put", [
        {"kind": "deployment", "role": "writer", "replicas": 2},
        {"kind": "deployment", "role": "reader", "replicas": 1}], False)
    assert [p["node"] for p in plan["processes"]] == [
        "T-put-writer-000", "T-put-writer-001", "T-put-reader-000"]
    assert plan["workers"] == [
        "T-put-reader-000", "T-put-writer-000", "T-put-writer-001"]
    assert len(events) == 3


def test_k8s_bind_rejects_missing_pods(monkeypatch):
    monkeypatch.setattr(
        fixtures.k8s_workers_module, "deployment_pods",
        lambda *a, **k: [])
    cluster = _k8s_cluster()
    plan = {"processes": [{"role": "writer", "node": None}]}
    fn = fixtures.k8s_deployment_module._bind_worker_pods
    with pytest.raises(surface.DeploymentError, match="0/1 pods"):
        fn(cluster, plan, "T", "put",
           [{"kind": "deployment", "role": "writer", "replicas": 1}], False)


def test_k8s_pod_ready_lines_fold_to_one_console_summary(monkeypatch, tmp_path,
                                                        capsys):
    """逐 pod ready 行只进 benchmark.log；控制台仅一行汇总（动作 + 数量/角色）。
    覆盖 per-role Deployment 与 split_pod（一 pod 双进程）两条绑定路径。"""
    u = fixtures.utils_module
    logf = tmp_path / "benchmark.log"
    u.set_detail_log(str(logf))
    with u._LOG_LOCK:
        u._AGG.clear()
    try:
        u.set_verbose(False)
        monkeypatch.setattr(
            fixtures.k8s_workers_module, "k8s_settings",
            lambda cluster: {"namespace": "ns",
                             "controller_workspace": "/ws"})
        monkeypatch.setattr(
            fixtures.k8s_workers_module, "wait_pod_ready",
            lambda cluster, pod, **k: ("10.0.0.1", "node-a"))
        monkeypatch.setattr(
            fixtures.k8s_workers_module, "_k8s_pod_host_ip",
            lambda c, ns, pod: "192.168.1.1")
        monkeypatch.setattr(
            fixtures.k8s_workers_module, "deployment_pods",
            lambda cluster, run_label, role, dry_run=False:
                ["T-put-%s-000" % role, "T-put-%s-001" % role])
        cluster = _k8s_cluster()
        plan = {"processes": [{"role": "writer", "node": None},
                              {"role": "writer", "node": None}]}
        fixtures.k8s_deployment_module._bind_worker_pods(
            cluster, plan, "T", "put",
            [{"kind": "deployment", "role": "writer", "replicas": 2}],
            False)
        out = capsys.readouterr().out
        assert "pod T-put-writer-000 ready" not in out
        assert "pod T-put-writer-001 ready" not in out
        assert out.count("[k8s] pods ready:") == 1
        assert "[k8s] pods ready: 2/2 (role=writer)" in out
        text = logf.read_text(encoding="utf-8")
        assert "[k8s] pod T-put-writer-000 ready (role=writer, ns=ns" in text
        assert "[k8s] pod T-put-writer-001 ready (role=writer, ns=ns" in text
        # split_pod（一 pod 双进程）路径同规则：role=client 汇总
        monkeypatch.setattr(
            fixtures.k8s_workers_module, "deployment_pods",
            lambda cluster, run_label, role, dry_run=False:
                ["T-put-client-000"])
        splan = {"split_pod": True,
                 "clients": [{"node": None}], "writers": [{"node": None}],
                 "readers": [{"node": None}], "processes": []}
        fixtures.k8s_deployment_module._bind_split_pods(
            _k8s_cluster(), splan, "T",
            [{"kind": "deployment", "role": "client", "replicas": 1}],
            False, fixtures.k8s_workers_module)
        out = capsys.readouterr().out
        assert "pod T-put-client-000 ready" not in out
        assert "[k8s] pods ready: 1/1 (role=client)" in out
    finally:
        u.set_verbose(False)
        with u._LOG_LOCK:
            u._AGG.clear()
        u.close_detail_log()


def test_k8s_single_role_binds_one_client_pod():
    """basic 单角色（kvtest/python）：单 client pod 承载全部实例。"""
    from moonperf.deployments.k8s import deployment as k8s_dep
    label = fixtures.k8s_lifecycle_module.k8s_run_label("T", "put")
    cluster = _k8s_cluster(**{"pod-a": {
        "kind": "k8s-pod", "_pod": "pod-a",
        "_run_label": label, "ip": "10.0.0.1"}})
    procs = [
        {"kind": "managed", "role": "writer", "iid": 0, "slot": 0,
         "port": 9101},
        {"kind": "managed", "role": "writer", "iid": 1, "slot": 0,
         "port": 9102},
    ]
    plan = {"process_mode": "single", "processes": procs,
            "instances": [{"iid": 0, "slot": 0}, {"iid": 1, "slot": 0}]}
    specs = k8s_dep._derive_worker_specs(plan)
    assert specs == [{"kind": "pod"}]
    k8s_dep._bind_worker_pods(cluster, plan, "T", "put", specs, False)
    assert plan["workers"] == ["pod-a"]
    assert [p["node"] for p in procs] == ["pod-a", "pod-a"]
    assert all(i["node"] == "pod-a" for i in plan["instances"])
