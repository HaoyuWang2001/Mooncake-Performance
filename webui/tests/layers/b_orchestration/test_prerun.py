#!/usr/bin/env python3
"""E-490：开跑前操作——序列、冻结契约、停止设施、快照、矩阵、身份推导。"""
import pytest

from layers.b_orchestration import fixtures

pytestmark = pytest.mark.layer


class FakeCDeploy:
    """记录式 C 面：run 级准备动作只记次序。"""

    def __init__(self, events):
        self.events = events

    def activate(self, ctx):
        self.events.append("activate")
        ctx["cluster"]["_activated"] = True

    def wipe_rendezvous_tree(self, ctx):
        self.events.append("wipe")

    def probe_store_capacity(self, ctx):
        self.events.append("probe")

    def log_settings(self, ctx):
        self.events.append("log_settings")

    def cleanup_leftovers(self, ctx):
        self.events.append("cleanup_leftovers")

    def prepare_environment(self, ctx):
        self.events.append("prepare_run")


@pytest.fixture
def prerun_env(monkeypatch, tmp_path):
    events = []
    deploy = FakeCDeploy(events)
    monkeypatch.setattr(fixtures.prerun, "deploy_for", lambda name: deploy)
    monkeypatch.setattr(fixtures.prerun, "apply_parallel_knobs",
                        lambda g: events.append("knobs"))
    monkeypatch.setattr(fixtures.prerun.lifecycle, "setup_stop",
                        lambda flags: events.append("stop"))
    monkeypatch.setattr(fixtures.prerun.lifecycle, "check_stop", lambda: None)
    monkeypatch.setattr(fixtures.prerun, "set_detail_log",
                        lambda path: events.append(("detail", path)))
    monkeypatch.setattr(fixtures.prerun, "close_detail_log", lambda: None)
    monkeypatch.setattr(fixtures.prerun.core_paths, "RESULTS_DIR",
                        str(tmp_path))
    monkeypatch.setattr(fixtures.prerun.time, "strftime",
                        lambda fmt: "20260101-0000")
    return events


def test_pre_run_sequence(prerun_env, tmp_path):
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs())
    seq = [e for e in prerun_env if isinstance(e, str)]
    assert seq == ["stop", "activate", "knobs", "wipe", "probe",
                   "log_settings", "cleanup_leftovers", "prepare_run"]
    assert ("detail", str(tmp_path / "20260101-0000" / "benchmark.log")) \
        in prerun_env
    assert ctx["ts"] == "20260101-0000"
    assert ctx["ts_dir"] == str(tmp_path / "20260101-0000")
    assert ctx["store_nodes"] == ["n1"]
    assert ctx["cluster"]["_activated"] is True
    assert ctx["cluster"]["_deploy"] == "ssh"


def test_pre_run_does_not_pollute_run_specs(prerun_env):
    specs = fixtures.make_run_specs()
    ctx = fixtures.prerun.pre_run(specs)
    assert "_activated" not in specs["channels"]["cluster"]
    assert "_deployment" not in specs["channels"]["cluster"]
    assert ctx["cluster"] is not specs["channels"]["cluster"]
    assert ctx["globals"] is not specs["channels"]["global"]


def test_pre_run_dry_run_skips_reap_and_local(prerun_env):
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs(dry_run=True))
    assert "cleanup_leftovers" not in prerun_env
    assert not any(isinstance(e, tuple) for e in prerun_env)
    assert "prepare_run" in prerun_env       # 部署准备带 dry_run 照常执行
    assert ctx["ts"] is not None


def test_pre_run_standalone_cleanup_returns_after_reap(prerun_env):
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs(specs=[]))
    assert prerun_env[-1] == "cleanup_leftovers"
    assert ctx["ts"] is None and ctx["ts_dir"] is None


def test_pre_run_unique_ts_dir(prerun_env, tmp_path):
    (tmp_path / "20260101-0000").mkdir()
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs())
    assert ctx["ts"] == "20260101-0000-1"


def test_pre_run_result_dir_must_stay_under_results(prerun_env):
    with pytest.raises(fixtures.prerun.ConfigError):
        fixtures.prerun.pre_run(
            fixtures.make_run_specs(result_dir="/tmp/outside-results"))


def test_pre_run_result_dir_must_not_exist(prerun_env, tmp_path):
    target = tmp_path / "run-x"
    target.mkdir()
    with pytest.raises(fixtures.prerun.ConfigError):
        fixtures.prerun.pre_run(
            fixtures.make_run_specs(result_dir=str(target)))


def test_pre_run_result_dir_flattens_ts(prerun_env, tmp_path):
    target = tmp_path / "parent" / "rank"
    ctx = fixtures.prerun.pre_run(
        fixtures.make_run_specs(result_dir=str(target)))
    assert ctx["ts"] == "parent-rank"
    assert ctx["ts_dir"] == str(target)


def test_master_type_validation(prerun_env):
    specs = fixtures.make_run_specs()
    specs["channels"]["global"].pop("master_type")
    with pytest.raises(fixtures.prerun.ConfigError):
        fixtures.prerun.pre_run(specs)


def test_matrix_activation(prerun_env, monkeypatch):
    class FakeProf:
        def load_matrix(self, path):
            return {"trigger": "whole_run",
                    "tools": {"mem": {"enabled": True}}}

    monkeypatch.setattr(fixtures.prerun, "_prof_core", lambda: FakeProf())
    ctx = fixtures.prerun.pre_run(
        fixtures.make_run_specs(profile="configs/_ssh/profile.json"))
    assert ctx["matrix"]["trigger"] == "whole_run"


def test_matrix_all_monitors_off_disables(prerun_env, monkeypatch):
    class FakeProf:
        def load_matrix(self, path):
            return {"trigger": "whole_run",
                    "tools": {"mem": {"enabled": True}}}

    monkeypatch.setattr(fixtures.prerun, "_prof_core", lambda: FakeProf())
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs(
        profile="configs/_ssh/profile.json", monitor_mem="off"))
    assert ctx["matrix"] is None


# ---- 停止设施：单一来源 + stop 文件 ----------------------------------------

def test_setup_stop_reads_flags(tmp_path, monkeypatch):
    calls = {}
    monkeypatch.setattr(fixtures.utils_module, "set_stop_file",
                        lambda p: calls.__setitem__("file", p))
    monkeypatch.setattr(fixtures.utils_module, "set_verbose",
                        lambda v: calls.__setitem__("verbose", v))
    fixtures.lifecycle.setup_stop(
        {"stop_file": str(tmp_path / "s.flag"), "verbose": True})
    assert calls == {"file": str(tmp_path / "s.flag"), "verbose": True}


def test_check_stop_honours_stop_file(tmp_path):
    stop = tmp_path / "stop.flag"
    fixtures.utils_module.set_stop_file(str(stop))
    try:
        fixtures.lifecycle.check_stop()        # 文件未出现：通过
        stop.write_text("1", encoding="utf-8")
        with pytest.raises(fixtures.StopRequested):
            fixtures.lifecycle.check_stop()
    finally:
        fixtures.utils_module.clear_stop()


# ---- 快照刷新：冻结视图与失败早报表 ----------------------------------------

def test_frozen_view_refreshes_snapshot():
    ctx = fixtures.make_ctx(
        collector=fixtures.RecordingCollector(),
        reporter=fixtures.RecordingReporter())
    ctx["cluster"]["nodes"]["n2"] = {"ip": "10.0.0.2"}
    view = fixtures.mainloop._frozen_view(ctx)
    assert "n2" in view["cluster_snapshot"]["nodes"]
    ctx["cluster"]["nodes"]["n3"] = {"ip": "10.0.0.3"}
    assert "n3" not in view["cluster_snapshot"]["nodes"]   # 提交即冻结


def test_failure_report_uses_fresh_snapshot(monkeypatch):
    monkeypatch.setattr(fixtures.lifecycle, "reap_leftovers", lambda ctx: None)
    ctx = fixtures.make_ctx()
    ctx["reporter"] = fixtures.RecordingReporter()
    ctx["cluster"]["nodes"]["pod-new"] = {"ip": "10.9.9.9"}
    exc = fixtures.ScenarioFailed(
        fixtures.make_workload("w1"), "run", ValueError("x"))
    fixtures.mainloop._handle_failure(ctx, exc)
    assert "pod-new" in ctx["reporter"].snapshots[-1]["nodes"]


def test_failure_handler_reports_diagnostics_after_fail_line(monkeypatch):
    """失败处理器：先打 [FAIL] 行，再按实例输出诊断（plan/cause 透传）。"""
    logs, calls = [], []

    class FakeDeploy(object):
        def report_failing(self, ctx, plan, exc):
            calls.append((plan, exc))
            logs.append("[diag] pinpoint")

    monkeypatch.setattr(fixtures.mainloop, "log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(fixtures.lifecycle, "reap_leftovers",
                        lambda ctx: None)
    monkeypatch.setattr(fixtures.mainloop, "deploy_for",
                        lambda name: FakeDeploy())
    ctx = fixtures.make_ctx()
    ctx["reporter"] = fixtures.RecordingReporter()
    cause = ValueError("x")
    cause.failing = [{"iid": 0, "node": "pod-a", "port": 9101}]
    plan = {"workers": ["pod-a"], "remote_log_dir": "/r/logs"}
    exc = fixtures.ScenarioFailed(
        fixtures.make_workload("w1"), "execute", cause, plan=plan)
    fixtures.mainloop._handle_failure(ctx, exc)
    assert calls == [(plan, cause)]
    assert logs[0].startswith("[FAIL] scenario w1:")
    assert logs[1] == "[diag] pinpoint"


def test_failure_handler_diagnostics_error_does_not_break(monkeypatch):
    """诊断自身失败只打 WARN，不破坏后续快照/早报表。"""
    logs = []

    class BoomDeploy(object):
        def report_failing(self, ctx, plan, exc):
            raise RuntimeError("diag boom")

    monkeypatch.setattr(fixtures.mainloop, "log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(fixtures.lifecycle, "reap_leftovers",
                        lambda ctx: None)
    monkeypatch.setattr(fixtures.mainloop, "deploy_for",
                        lambda name: BoomDeploy())
    ctx = fixtures.make_ctx()
    ctx["reporter"] = fixtures.RecordingReporter()
    fixtures.mainloop._handle_failure(
        ctx, fixtures.ScenarioFailed(
            fixtures.make_workload("w1"), "execute", RuntimeError("real")))
    assert any("diagnostics failed" in msg for msg in logs)
    assert ctx["reporter"].calls


def test_pre_run_logs_phase_dividers(prerun_env, capsys):
    fixtures.prerun.pre_run(fixtures.make_run_specs())
    out = capsys.readouterr().out
    assert "──── run 参数与环境 ────" in out
    assert "──── run 初始化 ────" in out
    assert out.index("run 参数与环境") < out.index("run 初始化")


# ---- worker 节点集解析（E-518）：计划期 N 的唯一来源 ------------------------

def test_pre_run_resolves_worker_nodes_ssh(prerun_env):
    """ssh：worker_nodes 取 cluster.json 的非内部节点。"""
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs())
    assert ctx["worker_nodes"] == ["n1"]


def test_pre_run_resolves_worker_nodes_k8s(prerun_env, monkeypatch):
    """k8s：worker_nodes 经 Deployment.cluster_targets（Ready 节点）解析。"""
    class K8sFakeDeploy(FakeCDeploy):
        def activate(self, ctx):
            self.events.append("activate")
            ctx["cluster"]["_controller"] = {"ip": "10.0.0.9"}

        def cluster_targets(self, ctx):
            self.events.append("cluster_targets")
            return ["w3", "w1", "w2"]

    fake = K8sFakeDeploy(prerun_env)
    monkeypatch.setattr(fixtures.prerun, "deploy_for", lambda name: fake)
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs(deploy="k8s"))
    assert ctx["worker_nodes"] == ["w3", "w1", "w2"]
    assert "cluster_targets" in prerun_env
    assert "_worker_nodes" not in ctx["cluster"]


def test_pre_run_empty_worker_nodes_is_explicit_error(prerun_env):
    """节点集为空：显式报错（不静默兜底 N=1）。"""
    specs = fixtures.make_run_specs()
    specs["channels"]["cluster"]["nodes"] = {}
    with pytest.raises(RuntimeError, match="non-empty cluster node set"):
        fixtures.prerun.pre_run(specs)


def test_pre_run_worker_nodes_not_resolved_for_cleanup_only(prerun_env):
    """无 workload 的 standalone cleanup：不解析节点集。"""
    ctx = fixtures.prerun.pre_run(fixtures.make_run_specs(specs=[]))
    assert "worker_nodes" not in ctx
