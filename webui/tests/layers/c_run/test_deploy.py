#!/usr/bin/env python3
"""E-485：部署轴真实实现——端口挂接、HTTP 寻址、清库门控、回拉、收尾删除。"""
import pytest

from layers.c_run import fixtures

pytestmark = pytest.mark.layer


@pytest.fixture
def port(monkeypatch):
    p = fixtures.FakePort()
    monkeypatch.setattr(fixtures.deploy_module, "deployment_for",
                        lambda cluster: p)
    return p


@pytest.fixture(autouse=True)
def _no_ledger_writes(monkeypatch):
    """清库/收尾测试不触碰真实 .state 文件。"""
    monkeypatch.setattr(fixtures.remove_keys_module, "state_remove_cfg",
                        lambda name: None)


def test_prepare_environment_maps_port(port):
    fixtures.SshDeploy().prepare_environment(fixtures.make_ctx())
    assert port.events == ["prepare_run"]


def test_teardown_triggers(port):
    d = fixtures.SshDeploy()
    ctx = fixtures.make_ctx(globals={"remote_dir": "/r"})
    d.cleanup_on_exit(ctx)
    d.cleanup_on_stop(ctx)
    d.cleanup_cluster(ctx)
    assert port.events == ["teardown:exit", "teardown:stop", "teardown:cleanup"]
    assert port.calls[-1] == ("teardown", "cleanup", {"remote_dir": "/r"})


def test_create_workers_and_upload(port):
    plan = {"name": "put", "remote_dir": "/r/scripts", "workers": ["n1"]}
    d = fixtures.SshDeploy()
    ctx = fixtures.make_ctx()
    d.create_workers(ctx, plan)
    d.upload_files(ctx, plan, ["a.sh"])
    assert port.events == ["ensure_workers", "wait_ready", "ship_payloads"]
    assert port.calls[0] == ("ensure_workers", "put")
    assert port.calls[-1] == ("ship_payloads", ["a.sh"], "put")


def test_exec_passes_dry_run(port):
    fixtures.SshDeploy().exec(
        fixtures.make_ctx(dry_run=True), "n1", "echo hi")
    assert port.calls[0] == ("exec", "n1", "echo hi", True)


def test_http_loopback(port):
    d = fixtures.SshDeploy()
    ctx = fixtures.make_ctx()
    port.exec_result = "200"
    assert d.http(ctx, "n1", 9101, "/start") is True
    cmd = port.calls[0][2]
    assert "127.0.0.1:9101/start" in cmd
    assert "-X POST" in cmd
    port.exec_result = "000"
    assert d.http(ctx, "n1", 9101, "/start") is False


def test_pull_files_all_or_one(port):
    d = fixtures.SshDeploy()
    ctx = fixtures.make_ctx()
    plan = {"workers": ["n1", "n2"]}
    assert d.pull_files(ctx, plan, "*.log", "/tmp/logs") == \
        ["/tmp/logs", "/tmp/logs"]
    assert [c[1] for c in port.calls] == ["n1", "n2"]
    d.pull_files(ctx, plan, "*.log", "/tmp/logs", worker="n2")
    assert port.calls[-1][1] == "n2"


def test_pull_files_skips_in_dry_run(port):
    assert fixtures.SshDeploy().pull_files(
        fixtures.make_ctx(dry_run=True), {"workers": ["n1"]},
        "*.log", "/tmp/x") == []
    assert port.calls == []


def test_remove_keys_config_end_scope(port):
    d = fixtures.SshDeploy()
    ctx = fixtures.make_ctx()
    target = {"worker": "n1", "runner": "/r/run_benchmark_basic.sh",
              "log_dir": "/r/logs/put", "log_name": "put.remove-keys-end"}
    assert d.remove_keys(ctx, fixtures.make_workload("put"),
                         "config-end", target) is True
    cmd = port.calls[0][2]
    assert "bash /r/run_benchmark_basic.sh remove-keys" in cmd
    assert "/r/logs/put/put.remove-keys-end.remove-keys.log" in cmd
    assert "--scope key-prefix" in cmd


def test_remove_keys_precheck_skip(port, monkeypatch):
    monkeypatch.setattr(fixtures.remove_keys_module, "_remove_skip_when_clean",
                        lambda g: True)
    monkeypatch.setattr(
        fixtures.remove_keys_module, "_store_usage_snapshot",
        lambda c, g: {"allocated": 0, "total": 1, "pct": 0.0,
                      "seg_alloc": [], "seg_cap": []})
    assert fixtures.SshDeploy().remove_keys(
        fixtures.make_ctx(), fixtures.make_workload("w1"), "pre-run",
        {"worker": "n1", "runner": "r", "log_dir": "d"}) is False
    assert port.events == []                     # 阶段未执行


def test_cleanup_leftovers_k8s(monkeypatch):
    events = []
    monkeypatch.setattr(fixtures.cleanup_ops, "reap_k8s_namespaces",
                        lambda ctx: events.append("ns"))
    monkeypatch.setattr(fixtures.cleanup_ops, "reap_state_entries",
                        lambda ctx, cfg_name=None: events.append("procs"))
    ctx = fixtures.make_ctx(
        cluster=fixtures.make_cluster(controller={"ip": "1.1.1.1"}))
    fixtures.K8sDeploy().cleanup_leftovers(ctx)
    assert events == ["ns", "procs"]


def test_cleanup_workers_ssh_reaps_cfg(monkeypatch):
    seen = []
    monkeypatch.setattr(fixtures.cleanup_ops, "reap_state_entries",
                        lambda ctx, cfg_name=None: seen.append(cfg_name))
    fixtures.SshDeploy().cleanup_workers(fixtures.make_ctx(), {"name": "put"})
    assert seen == ["put"]


def test_cleanup_workers_k8s_noop(port):
    assert fixtures.K8sDeploy().cleanup_workers(
        fixtures.make_ctx(), {"name": "put"}) is None
    assert port.events == []


def test_delete_run_workers(monkeypatch):
    calls = []
    monkeypatch.setattr(
        fixtures.cleanup_ops, "controller_run",
        lambda c, args, check=False: calls.append(args) or ("", 0))
    cluster = {
        "_deploy": "k8s", "_controller": {"ip": "1.1.1.1"},
        "k8s": {"namespace": "bench", "image": "img",
                "controller_workspace": "/work", "pod_workspace": "/pod"},
        "nodes": {
            "pod-a": {"kind": "k8s-pod", "_pod": "pod-a",
                      "_run_label": "run-x"},
            "node-b": {"ip": "10.0.0.2"},
        },
        "_k8s_deployments": ["dep-w"],
    }
    fixtures.cleanup_ops.delete_run_workers(
        fixtures.make_ctx(cluster=cluster))
    blob = " | ".join(" ".join(a) for a in calls)
    assert "delete deployment dep-w" in blob
    assert "delete pod pod-a" in blob
    assert "delete configmap" in blob
    assert "pod-a" not in cluster["nodes"]
    assert "node-b" in cluster["nodes"]


def test_reap_filters_cfg_and_marks(monkeypatch):
    ledger = [
        {"cfg": "put", "ip": "10.0.0.1", "pid": 101, "node": "n1",
         "marker": "mooncake_benchmark_client"},
        {"cfg": "get", "ip": "10.0.0.9", "pid": 202, "node": "n2"},
    ]
    writes = []
    monkeypatch.setattr(fixtures.cleanup_ops, "state_load",
                        lambda: list(ledger))
    monkeypatch.setattr(fixtures.cleanup_ops, "state_write",
                        lambda entries: writes.append(list(entries)))

    def fake_ssh(ip, node, cmd, quiet=False):
        if "kill -0" in cmd:
            return "ALIVE"
        if "grep -cF" in cmd:
            return "1"
        return ""

    monkeypatch.setattr(fixtures.cleanup_ops, "ssh_check_output", fake_ssh)
    monkeypatch.setattr(fixtures.cleanup_ops.time, "sleep", lambda s: None)
    fixtures.cleanup_ops.reap_state_entries(
        fixtures.make_ctx(), cfg_name="put")
    assert writes == [[ledger[1]]]               # 只处理 put，get 行保留


def test_http_dry_run_skips_probe(port):
    assert fixtures.SshDeploy().http(
        fixtures.make_ctx(dry_run=True), "n1", 9101, "/start") is True
    assert port.calls == []                   # dry-run 不触达节点


def test_http_connection_failure_is_not_ready(port):
    def boom(*a, **k):
        raise RuntimeError("kubectl exec rc=7")
    port.exec = boom
    assert fixtures.SshDeploy().http(
        fixtures.make_ctx(), "n1", 9101, "/health") is False


def test_report_failing_delegates_failing_entries(port):
    """带 .failing 的异常：把实例清单 + 计划坐标交给部署端口诊断。"""
    d = fixtures.SshDeploy()
    ctx = fixtures.make_ctx(ts="20261215-1541")
    plan = {"name": "kvtest_rank_smoke", "workers": ["pod-a", "pod-b"],
            "remote_log_dir": "/remote/logs"}
    exc = RuntimeError("health gate timed out")
    exc.failing = [{"iid": 0, "node": "pod-a", "port": 9101}]
    d.report_failing(ctx, plan, exc)
    assert port.events == ["diagnostics"]
    involved = port.calls[0][1]
    kw = port.calls[0][2]
    assert involved == ["pod-a", "pod-b"]
    assert kw["failing"] == [{"iid": 0, "node": "pod-a", "port": 9101}]
    assert kw["remote_log_dir"] == "/remote/logs"
    assert kw["ts"] == "20261215-1541"
    assert kw["cfg_name"] == "kvtest_rank_smoke"


def test_report_failing_falls_back_to_involved_nodes(port):
    """无 .failing 的异常：failing 为空，退回 involved 节点日志目录。"""
    fixtures.SshDeploy().report_failing(
        fixtures.make_ctx(ts="t"),
        {"name": "x", "workers": ["n1"], "remote_log_dir": "/r/logs"},
        RuntimeError("boom"))
    assert port.calls[0][2]["failing"] == []
    assert port.calls[0][1] == ["n1"]


def test_report_failing_swallows_diagnostics_error(port, monkeypatch):
    """诊断自身失败绝不顶替原始异常：只打 WARN。"""
    def boom(cluster, involved, **kwargs):
        raise RuntimeError("diag down")
    port.diagnostics = boom
    logs = []
    monkeypatch.setattr(fixtures.deploy_module, "log",
                        lambda msg: logs.append(msg))
    fixtures.SshDeploy().report_failing(
        fixtures.make_ctx(), {"name": "x", "workers": ["n1"]},
        RuntimeError("x"))
    assert any("failure diagnostics failed" in m for m in logs)


def test_report_failing_skips_dry_run(port):
    fixtures.SshDeploy().report_failing(
        fixtures.make_ctx(dry_run=True), {"name": "x"}, RuntimeError("x"))
    assert port.events == []


def test_k8s_diagnostics_reports_failing_instances(monkeypatch):
    """k8s 诊断：failing 实例走 pinpoint（不拉全量 pod 表）。"""
    calls = []

    class FakeBM(object):
        def _report_failing_instances(self, cluster, entries, rld, ts, k8s):
            calls.append(("pinpoint", entries, rld, ts, k8s))
            return True

        def _k8s_pods_wide(self, cluster):
            calls.append(("wide",))

        def _raw_log_dirs(self, cluster, involved, rld, ts):
            calls.append(("dirs", involved, rld, ts))

    monkeypatch.setattr(fixtures.k8s_deployment_module, "_bm",
                        lambda: FakeBM())
    cluster = {"_deploy": "k8s", "nodes": {}}
    entries = [{"iid": 0, "node": "pod-a", "port": 9101}]
    out = fixtures.k8s_deployment_module.K8sDeployment(
        cluster).diagnostics(cluster, ["pod-a"], ts="t",
                             remote_log_dir="/r", failing=entries)
    assert out is True
    assert calls == [("pinpoint", entries, "/r", "t", True)]


def test_k8s_diagnostics_falls_back_to_pods_wide_and_dirs(monkeypatch):
    calls = []

    class FakeBM(object):
        def _report_failing_instances(self, *a):
            raise AssertionError("pinpoint 不应被调用")

        def _k8s_pods_wide(self, cluster):
            calls.append("wide")

        def _raw_log_dirs(self, cluster, involved, rld, ts):
            calls.append(("dirs", list(involved), rld, ts))

    monkeypatch.setattr(fixtures.k8s_deployment_module, "_bm",
                        lambda: FakeBM())
    cluster = {"_deploy": "k8s", "nodes": {}}
    fixtures.k8s_deployment_module.K8sDeployment(cluster).diagnostics(
        cluster, ["pod-a", "pod-b"], ts="t", remote_log_dir="/r",
        failing=[])
    assert calls == ["wide", ("dirs", ["pod-a", "pod-b"], "/r", "t")]


def test_ssh_diagnostics_reports_failing_instances(monkeypatch):
    calls = []

    class FakeBM(object):
        def _report_failing_instances(self, cluster, entries, rld, ts, k8s):
            calls.append(("pinpoint", entries, rld, ts, k8s))
            return True

        def _raw_log_dirs(self, cluster, involved, rld, ts):
            calls.append(("dirs", list(involved), rld, ts))

    monkeypatch.setattr(fixtures.ssh_deployment_module, "_bm",
                        lambda: FakeBM())
    cluster = {"_deploy": "ssh", "nodes": {}}
    entries = [{"iid": 0, "node": "n1", "port": 9301}]
    fixtures.ssh_deployment_module.SSHDeployment(cluster).diagnostics(
        cluster, ["n1"], ts="t", remote_log_dir="/r", failing=entries)
    assert calls == [("pinpoint", entries, "/r", "t", False)]


def test_k8s_deploy_log_settings_lines(monkeypatch):
    logs = []
    monkeypatch.setattr(fixtures.deploy_module, "log",
                        lambda msg: logs.append(msg))
    cluster = {"k8s": {
        "namespace": "ns", "image": "img:tag",
        "controller_workspace": "/ws", "pod_workspace": "/pw",
        "template": "configs/_k8s/templates/benchmark-pod.lab.yaml.tpl"}}
    fixtures.K8sDeploy().log_settings(fixtures.make_ctx(cluster=cluster))
    assert logs[0].startswith("[k8s] namespace=ns | image=img:tag | yaml=")
    assert logs[0].endswith("benchmark-pod.lab.yaml.tpl")
    assert logs[1] == "[k8s] workspace: controller=/ws pod=/pw"


def test_remove_keys_stage_logs_running_and_done(port, monkeypatch):
    logs = []
    monkeypatch.setattr(fixtures.remove_keys_module, "log",
                        lambda msg: logs.append(msg))
    ctx = fixtures.make_ctx()
    target = {"worker": "n1", "runner": "/r/run.sh", "log_dir": "/r/logs",
              "log_name": "cfg", "when": "pre-run", "pull_to": None}
    fixtures.SshDeploy().remove_keys(
        ctx, fixtures.make_workload("cfg"), "pre-run", target)
    assert logs[0] == "[basic] remove-keys running..."
    assert logs[1].startswith("[basic] remove-keys done rc=0 elapsed=")
