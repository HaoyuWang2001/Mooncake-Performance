#!/usr/bin/env python3
"""E-483：B 层编排主循环——四路径（成功/失败/停止/bug）、失败契约单通道、
冻结视图后处理、收尾序列。"""
import pytest

from layers.b_orchestration import fixtures, surface

pytestmark = pytest.mark.layer


# ---- 主循环：成功 / 失败 / 停止 / bug -------------------------------------

def test_success_path_submits_frozen_view(env, monkeypatch):
    w = fixtures.make_workload("w1")
    outcome = fixtures.make_outcome("w1", sweep={"node": "n1"})
    runner = fixtures.FakeRunner(outcome=outcome)
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    submitted = []
    monkeypatch.setattr(fixtures.background, "submit",
                        lambda *args: submitted.append(args))
    seen = {}

    def fake_finalize(ctx, outcomes, failed, last_success):
        seen.update(outcomes=list(outcomes), failed=list(failed),
                    last=last_success)
        return {"mode": "run"}

    monkeypatch.setattr(fixtures.finalize, "finalize", fake_finalize)

    surface.run({"specs": [w]})

    assert runner.destroyed == 1
    assert len(submitted) == 1
    name, fn, view, workload, out = submitted[0]
    assert name == "w1" and fn is fixtures.postprocess.post_process
    assert workload is w and out is outcome
    assert isinstance(view, dict) and "collector" in view
    assert seen["outcomes"] == [outcome]
    assert seen["failed"] == []
    assert seen["last"] is outcome


def test_frozen_view_is_snapshot_not_live_ctx(env, monkeypatch):
    w = fixtures.make_workload("w1")
    outcome = fixtures.make_outcome("w1")
    runner = fixtures.FakeRunner(outcome=outcome)
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    submitted = []
    monkeypatch.setattr(fixtures.background, "submit",
                        lambda *args: submitted.append(args))
    monkeypatch.setattr(fixtures.finalize, "finalize",
                        lambda ctx, outcomes, failed, last: {})

    surface.run({"specs": [w]})
    view = submitted[0][2]

    env["flags"]["png"] = True
    env["store_nodes"].append("n2")
    assert view is not env
    assert view["flags"]["png"] is False
    assert view["store_nodes"] == ["n1"]


def test_failure_path_early_report_without_submit(env, monkeypatch):
    w = fixtures.make_workload("w1")
    exc = surface.ScenarioFailed(w, "run-window", ValueError("boom"),
                                 log_dir="/tmp/res/logs/w1")
    runner = fixtures.FakeRunner(raises=exc)
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    submitted = []
    monkeypatch.setattr(fixtures.background, "submit",
                        lambda *args: submitted.append(args))
    seen = {}
    monkeypatch.setattr(
        fixtures.finalize, "finalize",
        lambda ctx, outcomes, failed, last: seen.update(
            outcomes=list(outcomes), failed=list(failed), last=last) or {})
    env["deploy"] = "k8s"

    surface.run({"specs": [w]})

    reporter = env["reporter"]
    assert reporter.calls[0][0] == "write_workload_report"
    assert reporter.calls[0][2] is True            # early=True
    assert submitted == []
    assert seen["failed"] == ["w1"]
    assert seen["outcomes"] == []
    assert seen["last"] is None
    assert env.get("k8s_keep_debug") is True       # 失败留 ns 供排障


def test_failure_path_still_destroys_runner(env, monkeypatch):
    w = fixtures.make_workload("w1")
    exc = surface.ScenarioFailed(w, "launch", RuntimeError("x"))
    runner = fixtures.FakeRunner(raises=exc)
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    monkeypatch.setattr(fixtures.finalize, "finalize",
                        lambda ctx, outcomes, failed, last: {})

    surface.run({"specs": [w]})
    assert runner.destroyed == 1


def test_stop_requested_settles_and_reraises(env, monkeypatch):
    w = fixtures.make_workload("w1")
    runner = fixtures.FakeRunner(raises=fixtures.StopRequested("stop"))
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    events = []
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_stop",
                        lambda ctx: events.append("cleanup_on_stop"))
    monkeypatch.setattr(fixtures.lifecycle, "unregister_cleanup",
                        lambda: events.append("unregister"))

    with pytest.raises(fixtures.StopRequested):
        surface.run({"specs": [w]})
    assert runner.destroyed == 1
    assert "cleanup_on_stop" in events
    assert "unregister" in events


def test_stop_during_finalize_logs_settlement(env, monkeypatch):
    """停止落在收尾窗口（sweep-end 抛 StopRequested）时，日志尾巴仍是
    「停止收尾」+ 终局行，不会被 finalize 的分隔线截断。"""
    logs, phases = [], []
    monkeypatch.setattr(fixtures.mainloop, "log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(fixtures.mainloop, "log_phase",
                        lambda name, level=1: phases.append(name))
    runner = fixtures.FakeRunner(outcome=fixtures.make_outcome("w1"))
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)

    def finalize_raises(*args):
        raise fixtures.StopRequested("stop")

    monkeypatch.setattr(fixtures.finalize, "finalize", finalize_raises)
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_stop", lambda ctx: None)
    monkeypatch.setattr(fixtures.lifecycle, "unregister_cleanup", lambda: None)

    with pytest.raises(fixtures.StopRequested):
        surface.run({"specs": [fixtures.make_workload("w1")]})

    assert phases[-1] == "停止收尾"
    assert logs[-1].startswith("[STOP] cleanup done")


def test_bug_exception_propagates_uncaught(env, monkeypatch):
    w = fixtures.make_workload("w1")
    runner = fixtures.FakeRunner(raises=ValueError("bug"))
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    events = []
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_stop",
                        lambda ctx: events.append("cleanup_on_stop"))
    seen = []
    monkeypatch.setattr(fixtures.finalize, "finalize",
                        lambda *a: seen.append(a))

    with pytest.raises(ValueError, match="bug"):
        surface.run({"specs": [w]})
    assert runner.destroyed == 1
    assert events == [] and seen == []


def test_dry_run_returns_without_finalize(env, monkeypatch):
    w = fixtures.make_workload("w1")
    outcome = fixtures.make_outcome("w1", artifacts=False)
    runner = fixtures.FakeRunner(outcome=outcome)
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    seen = []
    monkeypatch.setattr(fixtures.finalize, "finalize",
                        lambda *a: seen.append(a))
    env["dry_run"] = True

    result = surface.run({"specs": [w]})
    assert result == {"mode": "dry-run", "ts": env["ts"], "ts_dir": None,
                      "ok": ["w1"], "failed": []}
    assert seen == []


# ---- 后处理 ----------------------------------------------------------------

def test_post_process_reduce_then_report():
    events = []
    ctx = fixtures.make_ctx()
    ctx["collector"] = fixtures.RecordingCollector(events)
    ctx["reporter"] = fixtures.RecordingReporter(events)
    w = fixtures.make_workload("w1")
    outcome = fixtures.make_outcome("w1")

    out = fixtures.postprocess.post_process(ctx, w, outcome)

    assert out is outcome
    assert events == ["reduce", "write_workload_report"]
    assert outcome.rows == [{"cfg": "w1", "instance": "TOTAL"}]


# ---- 收尾 ------------------------------------------------------------------

def test_finalize_sequence_order(env, monkeypatch):
    events = []
    ctx = env
    ctx["reporter"] = fixtures.RecordingReporter(events)
    outcome = fixtures.make_outcome("w1", sweep={"node": "n1"})
    monkeypatch.setattr(fixtures.background, "join",
                        lambda *a, **k: [("w1", True, outcome, None)])

    class FakeDeploy:
        def remove_keys(self, ctx, workload, scope, target=None):
            events.append("remove_keys:" + scope)
            return True

        def cleanup_run_workers(self, ctx):
            events.append("cleanup_run_workers")

    monkeypatch.setattr(fixtures.finalize, "deploy_for",
                        lambda name: FakeDeploy())
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_exit",
                        lambda ctx: events.append("cleanup_on_exit"))

    result = fixtures.finalize.finalize(ctx, [outcome], [], outcome)

    assert events == ["write_run_report", "remove_keys:full",
                      "cleanup_run_workers", "cleanup_on_exit",
                      "cleanup_intermediates"]
    assert result["ok"] == ["w1"] and result["failed"] == []


def test_finalize_background_failure_appended_to_failed(env, monkeypatch):
    ctx = env
    events = []
    ctx["reporter"] = fixtures.RecordingReporter(events)
    outcome = fixtures.make_outcome("w1")
    monkeypatch.setattr(
        fixtures.background, "join",
        lambda *a, **k: [("w1", False, None, RuntimeError("csv boom"))])
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_exit",
                        lambda ctx: events.append("cleanup_on_exit"))

    result = fixtures.finalize.finalize(ctx, [outcome], [], outcome)

    assert result["failed"] == ["w1"]
    assert result["ok"] == []
    assert ("cleanup_intermediates", ["w1"]) in ctx["reporter"].calls


def test_finalize_clean_up_reaps_before_cluster_cleanup(env, monkeypatch):
    events = []
    ctx = env
    ctx["reporter"] = fixtures.RecordingReporter(events)
    ctx["flags"]["clean_up"] = True
    monkeypatch.setattr(fixtures.background, "join", lambda *a, **k: [])
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_exit", lambda ctx: None)
    monkeypatch.setattr(fixtures.lifecycle, "reap_leftovers",
                        lambda ctx: events.append("reap"))
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_cluster",
                        lambda ctx: events.append("cleanup_cluster"))

    fixtures.finalize.finalize(ctx, [], [], None)

    assert events.index("reap") < events.index("cleanup_cluster")
    assert events.index("cleanup_intermediates") < events.index("reap")


def test_finalize_keep_debug_skips_teardown_and_holds(env, monkeypatch):
    events = []
    ctx = env
    ctx["reporter"] = fixtures.RecordingReporter(events)
    ctx["k8s_keep_debug"] = True
    monkeypatch.setattr(fixtures.background, "join", lambda *a, **k: [])
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_exit",
                        lambda ctx: events.append("cleanup_on_exit"))

    def hold(ctx):
        events.append("hold")
        raise fixtures.StopRequested("stop")

    monkeypatch.setattr(fixtures.lifecycle, "hold_for_debug", hold)

    with pytest.raises(fixtures.StopRequested):
        fixtures.finalize.finalize(ctx, [], [], None)
    assert "cleanup_on_exit" not in events
    assert "hold" in events


def _set_stop_file(monkeypatch, tmp_path):
    import threading
    stop = tmp_path / "STOP"
    stop.write_text("1", encoding="utf-8")
    monkeypatch.setattr(fixtures.utils_module, "_STOP_FILE", str(stop))
    monkeypatch.setattr(fixtures.utils_module, "_STOP_EVENT",
                        threading.Event())


def test_cleanup_mode_disables_stop_gate(tmp_path, monkeypatch):
    _set_stop_file(monkeypatch, tmp_path)
    assert fixtures.utils_module.stop_requested() is True
    fixtures.utils_module.set_cleanup_mode(True)
    try:
        assert fixtures.utils_module.stop_requested() is False
    finally:
        fixtures.utils_module.set_cleanup_mode(False)
    assert fixtures.utils_module.stop_requested() is True


def test_cleanup_on_stop_bypasses_stop_gate(tmp_path, monkeypatch):
    import moonperf.execution as execution
    _set_stop_file(monkeypatch, tmp_path)
    seen = {}

    class D:
        def cleanup_on_stop(self, ctx):
            seen["stop"] = fixtures.utils_module.stop_requested()

    monkeypatch.setattr(execution, "deploy_for", lambda name: D())
    fixtures.lifecycle.cleanup_on_stop({"deploy": "ssh"})
    assert seen["stop"] is False
    # 收尾结束恢复门控
    assert fixtures.utils_module.stop_requested() is True


def test_mainloop_logs_scenario_header_and_dry_complete(env, monkeypatch):
    logs, phases = [], []
    monkeypatch.setattr(fixtures.mainloop, "log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(fixtures.mainloop, "log_phase",
                        lambda name, level=1: phases.append(name))
    runner = fixtures.FakeRunner(outcome=fixtures.make_outcome("w1"))
    monkeypatch.setattr(fixtures.mainloop, "runner_for",
                        lambda workload: runner)
    env["dry_run"] = True

    result = surface.run({"specs": [fixtures.make_workload("w1")]})
    assert result["mode"] == "dry-run"
    assert phases == ["场景 w1 (engine=python, scenario=basic)"]
    assert "dry-run complete, no artifacts written" in logs


def test_finalize_logs_wrap_phase_sweep_skipped_and_done(env, monkeypatch):
    logs, phases = [], []
    monkeypatch.setattr(fixtures.finalize, "log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(fixtures.finalize, "log_phase",
                        lambda name, level=1: phases.append(name))
    ctx = env
    ctx["reporter"] = fixtures.RecordingReporter()
    outcome = fixtures.make_outcome("w1", sweep={"node": "n1"})
    monkeypatch.setattr(fixtures.background, "join", lambda *a, **k: [])

    class FakeDeploy:
        def remove_keys(self, ctx, workload, scope, target=None):
            return False

        def cleanup_run_workers(self, ctx):
            pass

    monkeypatch.setattr(fixtures.finalize, "deploy_for",
                        lambda name: FakeDeploy())
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_exit", lambda ctx: None)

    fixtures.finalize.finalize(ctx, [outcome], [], outcome)
    assert phases == ["运行收尾"]
    assert "sweep-end remove-keys skipped (store already clean)" in logs
    assert any(msg.startswith("done. results in ") for msg in logs)


def test_finalize_keep_debug_keeps_workers_and_prints_hold_phase(env, monkeypatch):
    """失败保持现场：即使进入收尾也不删工作单元（pod/deployment/configmap
    留到 STOP），阶段线打「异常处理」而非「运行收尾」，阻塞在 hold。"""
    logs, phases, events = [], [], []
    monkeypatch.setattr(fixtures.finalize, "log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(fixtures.finalize, "log_phase",
                        lambda name, level=1: phases.append(name))
    ctx = env
    ctx["reporter"] = fixtures.RecordingReporter(events)
    ctx["k8s_keep_debug"] = True
    monkeypatch.setattr(fixtures.background, "join", lambda *a, **k: [])
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_exit",
                        lambda ctx: events.append("cleanup_on_exit"))

    class FakeDeploy:
        def cleanup_run_workers(self, ctx):
            events.append("cleanup_run_workers")

    monkeypatch.setattr(fixtures.finalize, "deploy_for",
                        lambda name: FakeDeploy())

    def hold(ctx):
        events.append("hold")
        raise fixtures.StopRequested("stop")

    monkeypatch.setattr(fixtures.lifecycle, "hold_for_debug", hold)

    with pytest.raises(fixtures.StopRequested):
        fixtures.finalize.finalize(ctx, [], ["w1"], None)
    assert phases == ["异常处理"]
    assert "cleanup_run_workers" not in events
    assert "cleanup_on_exit" not in events
    assert "hold" in events
    assert any(msg.startswith("done. results in ") for msg in logs)


def test_finalize_keep_debug_with_clean_up_skips_hold(env, monkeypatch):
    """--clean-up + keep-debug：仍不删工作单元/不拆部署，但不 hold。"""
    phases, events = [], []
    monkeypatch.setattr(fixtures.finalize, "log_phase",
                        lambda name, level=1: phases.append(name))
    ctx = env
    ctx["reporter"] = fixtures.RecordingReporter(events)
    ctx["k8s_keep_debug"] = True
    ctx["flags"]["clean_up"] = True
    monkeypatch.setattr(fixtures.background, "join", lambda *a, **k: [])
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_exit",
                        lambda ctx: events.append("cleanup_on_exit"))
    monkeypatch.setattr(fixtures.lifecycle, "reap_leftovers",
                        lambda ctx: events.append("reap"))
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_cluster",
                        lambda ctx: events.append("cleanup_cluster"))

    class FakeDeploy:
        def cleanup_run_workers(self, ctx):
            events.append("cleanup_run_workers")

    monkeypatch.setattr(fixtures.finalize, "deploy_for",
                        lambda name: FakeDeploy())
    monkeypatch.setattr(fixtures.lifecycle, "hold_for_debug",
                        lambda ctx: events.append("hold"))

    fixtures.finalize.finalize(ctx, [], ["w1"], None)
    assert phases == ["运行收尾"]
    assert "cleanup_run_workers" not in events
    assert "cleanup_on_exit" not in events
    assert "hold" not in events
    assert events.index("reap") < events.index("cleanup_cluster")


def test_stop_settles_logs_wrap_phase_before_cleanup(env, monkeypatch):
    """STOP/Ctrl+C（含异常处理 hold 后 STOP）→「停止收尾」阶段线、
    requested/done 终局行、停机清理。"""
    events = []
    monkeypatch.setattr(fixtures.mainloop, "log_phase",
                        lambda name, level=1: events.append(("phase", name)))
    monkeypatch.setattr(fixtures.mainloop, "log",
                        lambda msg: events.append(("log", msg)))
    monkeypatch.setattr(fixtures.lifecycle, "cleanup_on_stop",
                        lambda ctx: events.append("cleanup_on_stop"))
    monkeypatch.setattr(fixtures.lifecycle, "unregister_cleanup",
                        lambda: events.append("unregister"))

    fixtures.mainloop._settle_on_stop(env, [])
    assert events[0] == ("phase", "停止收尾")
    assert events[1] == ("log", "[STOP] requested: joining background tasks "
                                "and cleaning up ...")
    assert events[2] == "cleanup_on_stop"
    assert events[3][0] == "log"
    assert events[3][1].startswith("[STOP] cleanup done")
    assert events[4] == "unregister"
