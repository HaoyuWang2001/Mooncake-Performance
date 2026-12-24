#!/usr/bin/env python3
"""E-532：失败路径抢救收集——basic 多窗口某组失败时，已跑完窗口的
map 产物仍拉回本地（供早报表渲染）；停机路径不抢救，抢救失败不吞原始异常。"""
import os

import pytest

from moonperf.execution import runner as runner_module
from layers.c_run import fixtures, surface

pytestmark = pytest.mark.layer


def _entries():
    return [
        {"worker": "n1", "log": "/remote/logs/w1.benchmark_c1_t1_4KB.log",
         "role": "writer", "size": "4KB"},
        {"worker": "n1", "log": "/remote/logs/w1.benchmark_c1_t1_8KB.log",
         "role": "writer", "size": "8KB"},
    ]


def test_failure_rescues_recorded_entries_before_cleanup(monkeypatch):
    events = []
    seen = []

    def fake_map(ctx, plan, deploy, entries):
        events.append("rescue.map")
        seen.append(list(entries))
        return ["/tmp/res/logs/w1/4KB.stats.json"]

    monkeypatch.setattr(runner_module, "map_and_pull", fake_map)
    ctx = fixtures.make_ctx()
    ctx["_log_entries"] = _entries()
    runner = fixtures.FakeRunner(
        events, scenario=fixtures.RecordingScenario(
            events, raises=RuntimeError("window boom")))
    with pytest.raises(surface.ScenarioFailed) as ei:
        runner.run(ctx, fixtures.make_workload("w1"))
    assert seen == [_entries()]
    assert "_log_entries" not in ctx
    assert isinstance(ei.value.cause, RuntimeError)
    assert events.index("rescue.map") < events.index(
        "deploy.cleanup_workers")


def test_stop_skips_rescue(monkeypatch):
    called = []
    monkeypatch.setattr(runner_module, "map_and_pull",
                        lambda *a, **k: called.append(1) or [])
    events = []
    ctx = fixtures.make_ctx()
    ctx["_log_entries"] = _entries()
    runner = fixtures.FakeRunner(
        events, scenario=fixtures.RecordingScenario(
            events, raises=fixtures.FakeStop("stop")))
    with pytest.raises(fixtures.FakeStop):
        runner.run(ctx, fixtures.make_workload("w1"))
    assert called == []
    assert "deploy.cleanup_workers" not in events


def test_rescue_failure_is_warn_only(monkeypatch, capsys):
    def boom(*a, **k):
        raise RuntimeError("map down")

    monkeypatch.setattr(runner_module, "map_and_pull", boom)
    events = []
    ctx = fixtures.make_ctx()
    ctx["_log_entries"] = _entries()
    runner = fixtures.FakeRunner(
        events, scenario=fixtures.RecordingScenario(
            events, raises=ValueError("window boom")))
    with pytest.raises(surface.ScenarioFailed) as ei:
        runner.run(ctx, fixtures.make_workload("w1"))
    assert isinstance(ei.value.cause, ValueError)
    assert "deploy.cleanup_workers" in events
    out = capsys.readouterr().out
    assert "[WARN] [rescue]" in out


def test_rescue_no_entries_or_dry_run_is_noop(monkeypatch):
    called = []
    monkeypatch.setattr(runner_module, "map_and_pull",
                        lambda *a, **k: called.append(1) or [])
    for ctx in (fixtures.make_ctx(), fixtures.make_ctx(dry_run=True)):
        if ctx.get("dry_run"):
            ctx["_log_entries"] = _entries()
        events = []
        runner = fixtures.FakeRunner(
            events, scenario=fixtures.RecordingScenario(
                events, raises=RuntimeError("boom")))
        with pytest.raises(surface.ScenarioFailed):
            runner.run(ctx, fixtures.make_workload("w1"))
    assert called == []


def test_rescue_pulls_raw_logs_when_flag_set(monkeypatch):
    monkeypatch.setattr(runner_module, "map_and_pull", lambda *a, **k: [])
    events = []
    ctx = fixtures.make_ctx(flags={"pull_raw_logs": True, "png": False})
    ctx["_log_entries"] = _entries()
    runner = fixtures.FakeRunner(
        events,
        engine=fixtures.RecordingEngine(
            events, plan={"entries": ["e1"], "name": "w1",
                          "remote_log_dir": "/remote/logs"}),
        scenario=fixtures.RecordingScenario(
            events, raises=RuntimeError("boom")))
    with pytest.raises(surface.ScenarioFailed):
        runner.run(ctx, fixtures.make_workload("w1"))
    assert ("pull_files", "/remote/logs/*.log",
            "/tmp/res/logs/w1") in runner.deploy.calls


class _MapDeploy(fixtures.RecordingDeploy):
    """真实 map_and_pull 通道：记录 logstats exec；pull 时模拟远端产物。"""

    def __init__(self, events, done_stats):
        super().__init__(events)
        self.done_stats = list(done_stats)
        self.execs = []

    def exec(self, ctx, worker, cmd, **kwargs):
        self.events.append("deploy.exec")
        self.execs.append(cmd)
        return ""

    def pull_files(self, ctx, plan, pattern, to, *, worker=None):
        self.events.append("deploy.pull_files")
        self.calls.append(("pull_files", pattern, to))
        if pattern.endswith("*.stats.json"):
            os.makedirs(to, exist_ok=True)
            for name in self.done_stats:
                with open(os.path.join(to, name), "w", encoding="utf-8") as f:
                    f.write("{}")
        return []


def test_failure_rescue_delivers_completed_window_artifacts(tmp_path):
    """端到端接缝：4KB 窗口跑完、8KB 窗口失败 → 本地仍有 4KB stats 产物。"""
    events = []
    deploy = _MapDeploy(events, ["w1.benchmark_c1_t1_4KB.log.stats.json"])
    ctx = fixtures.make_ctx()
    ctx["ts_dir"] = str(tmp_path)
    ctx["_log_entries"] = _entries()
    runner = fixtures.FakeRunner(
        events,
        engine=fixtures.RecordingEngine(
            events, plan={"entries": ["e1"], "name": "w1",
                          "remote_log_dir": "/remote/logs",
                          "remote_dir": "/remote/scripts"}),
        deploy=deploy,
        scenario=fixtures.RecordingScenario(
            events, raises=RuntimeError("8KB window failed")))
    with pytest.raises(surface.ScenarioFailed):
        runner.run(ctx, fixtures.make_workload("w1"))
    # 两个窗口的 logstats 都尝试过（失败窗口的日志由 logstats 自行降级）
    assert len(deploy.execs) == 2
    assert all("logstats.py" in c for c in deploy.execs)
    local = os.path.join(str(tmp_path), "logs", "w1")
    assert os.path.isfile(os.path.join(
        local, "w1.benchmark_c1_t1_4KB.log.stats.json"))
    assert events.index("deploy.exec") < events.index(
        "deploy.cleanup_workers")
