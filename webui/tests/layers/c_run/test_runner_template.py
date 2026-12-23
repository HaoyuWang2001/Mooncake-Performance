#!/usr/bin/env python3
"""E-484：C 层接口重塑——Runner 模板四段序列、失败契约、停机穿透、8 格装配。"""
import pytest

from layers.c_run import fixtures, surface

pytestmark = pytest.mark.layer


def test_template_call_sequence():
    events = []
    runner = fixtures.FakeRunner(events)
    outcome = runner.run(fixtures.make_ctx(), fixtures.make_workload("w1"))
    assert events == [
        "scenario.plan", "engine.realize", "scenario.prepare",
        "deploy.create_workers", "engine.prepare", "engine.files",
        "deploy.upload_files",
        "scenario.execute", "deploy.remove_keys:config-end",
    ]
    assert outcome.name == "w1"


def test_template_failure_contract():
    events = []
    boom = ValueError("boom")
    runner = fixtures.FakeRunner(
        events, scenario=fixtures.RecordingScenario(events, raises=boom))
    with pytest.raises(surface.ScenarioFailed) as ei:
        runner.run(fixtures.make_ctx(), fixtures.make_workload("w1"))
    exc = ei.value
    assert exc.stage == "execute"
    assert exc.cause is boom
    assert exc.name == "w1"
    assert "deploy.cleanup_workers" in events


def test_template_failure_stage():
    events = []
    runner = fixtures.FakeRunner(
        events, engine=fixtures.RecordingEngine(
            events, raises=RuntimeError("plan boom")))
    with pytest.raises(surface.ScenarioFailed) as ei:
        runner.run(fixtures.make_ctx(), fixtures.make_workload("w1"))
    assert ei.value.stage == "plan"


def test_template_stop_passes_through():
    events = []
    runner = fixtures.FakeRunner(
        events,
        scenario=fixtures.RecordingScenario(
            events, raises=fixtures.FakeStop("stop")))
    with pytest.raises(fixtures.FakeStop):
        runner.run(fixtures.make_ctx(), fixtures.make_workload("w1"))
    # 停机不是失败：进程级收尾归 destroy，不在此处清理
    assert "deploy.cleanup_workers" not in events


def test_template_destroy_idempotent():
    events = []
    runner = fixtures.FakeRunner(events)
    ctx = fixtures.make_ctx()
    runner.run(ctx, fixtures.make_workload("w1"))
    runner.destroy(ctx)
    runner.destroy(ctx)                      # 幂等：不抛
    assert events.count("deploy.cleanup_workers") == 2


def test_template_raw_pull_conditional():
    events = []
    runner = fixtures.FakeRunner(events)
    runner.run(fixtures.make_ctx(flags={"pull_raw_logs": True, "png": False}),
               fixtures.make_workload("w1"))
    assert events.count("deploy.pull_files") == 1

    quiet = []
    fixtures.FakeRunner(quiet).run(fixtures.make_ctx(),
                                   fixtures.make_workload("w1"))
    assert "deploy.pull_files" not in quiet


def test_template_outcome_fields():
    runner = fixtures.FakeRunner([])
    outcome = runner.run(fixtures.make_ctx(), fixtures.make_workload("w1"))
    assert outcome.sweep_target == {"node": "n1"}
    assert outcome.report_kwargs == {"mode": "basic"}
    assert outcome.has_artifacts is True
    assert outcome.log_dir.endswith("/logs/w1")

    dry = fixtures.FakeRunner([]).run(
        fixtures.make_ctx(dry_run=True), fixtures.make_workload("w1"))
    assert dry.has_artifacts is False


def test_template_on_workload_end_hook():
    calls = []
    ctx = fixtures.make_ctx(
        on_workload_end=lambda *args: calls.append(args))
    fixtures.FakeRunner([]).run(ctx, fixtures.make_workload("w1"))
    assert len(calls) == 1
    _, workload, plan, result = calls[0]
    assert workload["workload"]["name"] == "w1"
    assert plan == {"entries": ["e1"]}          # 钩子收到的是物理计划（realize 之后）
    assert result["sweep_target"] == {"node": "n1"}


def test_eight_cells_assemble():
    for engine in ("python", "kvtest"):
        for scenario in ("basic", "pipeline"):
            for deploy in ("ssh", "k8s"):
                r = surface.runner_for(
                    {"engine": engine, "scenario": scenario,
                     "deploy": deploy})
                assert isinstance(r, surface.Runner)
                assert r.scenario.__class__.__name__ in ("Basic", "Pipeline")
                assert r.engine.__class__.__name__ in ("Python", "Kvtest")
                assert r.deploy.__class__.__name__ in ("SshDeploy", "K8sDeploy")


def test_template_sets_primary_node():
    class WorkersEngine(fixtures.RecordingEngine):
        def realize(self, plan):
            self.events.append("engine.realize")
            return {"workers": ["pod-a"]}

    workload = fixtures.make_workload("w1")
    fixtures.FakeRunner([], engine=WorkersEngine([])).run(
        fixtures.make_ctx(), workload)
    assert workload["workload"]["cfg"]["_primary_node"] == "pod-a"

    workload = fixtures.make_workload("w1")
    workload["workload"]["cfg"]["client_node"] = "c1"
    fixtures.FakeRunner([], engine=WorkersEngine([])).run(
        fixtures.make_ctx(), workload)
    assert workload["workload"]["cfg"]["_primary_node"] == "c1"


def test_template_k8s_ignores_client_node(capsys):
    """k8s 部署禁止读取 ssh 时代的 client_node：取物化 worker 并 WARN。"""
    class WorkersEngine(fixtures.RecordingEngine):
        def realize(self, plan):
            self.events.append("engine.realize")
            return {"workers": ["pod-a"]}

    class K8sRecordingDeploy(fixtures.RecordingDeploy):
        ignores_client_node = True

    workload = fixtures.make_workload("w1")
    workload["workload"]["cfg"]["client_node"] = "node3"
    events = []
    fixtures.FakeRunner([], engine=WorkersEngine([]),
                        deploy=K8sRecordingDeploy(events)).run(
        fixtures.make_ctx(), workload)
    assert workload["workload"]["cfg"]["_primary_node"] == "pod-a"
    out = capsys.readouterr().out
    assert "WARN" in out and "client_node=node3" in out


def test_runner_failure_passes_plan_to_scenario_failed():
    """失败时物理计划随 ScenarioFailed 交给 B（失败诊断取 workers/日志目录）。"""
    events = []
    boom = ValueError("boom")
    runner = fixtures.FakeRunner(
        events, scenario=fixtures.RecordingScenario(events, raises=boom))
    with pytest.raises(surface.ScenarioFailed) as ei:
        runner.run(fixtures.make_ctx(), fixtures.make_workload("w1"))
    assert ei.value.plan is runner.engine.plan


def test_template_plan_view_injects_worker_nodes():
    """计划期视图带 _worker_nodes（B 解析的节点集）；冻结 workload 不被改。"""
    seen = {}

    class CaptureScenario(fixtures.RecordingScenario):
        def plan(self, workload):
            seen["workload"] = workload
            return super().plan(workload)

    events = []
    workload = fixtures.make_workload("w1")
    workload["cluster"] = {"nodes": {"n1": {}}}
    ctx = fixtures.make_ctx(worker_nodes=["n1", "n2"])
    fixtures.FakeRunner(events, scenario=CaptureScenario(events)).run(
        ctx, workload)
    assert seen["workload"]["cluster"]["_worker_nodes"] == ["n1", "n2"]
    assert "_worker_nodes" not in workload["cluster"]      # 原件未被改
    assert seen["workload"] is not workload


def test_template_plan_view_absent_without_worker_nodes():
    """ctx 无 worker_nodes（旧夹具）：workload 原样传给场景轴。"""
    seen = {}

    class CaptureScenario(fixtures.RecordingScenario):
        def plan(self, workload):
            seen["workload"] = workload
            return super().plan(workload)

    events = []
    workload = fixtures.make_workload("w1")
    fixtures.FakeRunner(events, scenario=CaptureScenario(events)).run(
        fixtures.make_ctx(), workload)
    assert seen["workload"] is workload


def test_template_records_runtime_counts_in_cfg():
    """运行期真实值写入 cfg（legacy 同款键：_writer_count/_reader_count/_kvtest_nodes）。"""
    class MultiRoleEngine(fixtures.RecordingEngine):
        def realize(self, plan):
            self.events.append("engine.realize")
            return {"writers": [{"iid": 0}, {"iid": 1}],
                    "readers": [{"iid": 2}, {"iid": 3}],
                    "node_count": 2, "process_mode": "split"}

    workload = fixtures.make_workload("w1")
    workload["workload"]["cfg"].update({"duration": 10, "notify_count": 1})
    ctx = fixtures.make_ctx(worker_nodes=["n1", "n2"])
    fixtures.FakeRunner([], engine=MultiRoleEngine([])).run(ctx, workload)
    cfg = workload["workload"]["cfg"]
    assert cfg["_writer_count"] == 2
    assert cfg["_reader_count"] == 2
    assert cfg["_kvtest_nodes"] == 2


def test_runner_emits_stage_dividers(capsys):
    """Runner 按阶段输出 资源创建/收集/清理收尾 分隔线（pipeline）。"""
    events = []
    workload = {"engine": "kvtest", "scenario": "pipeline", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": {}}}
    runner = fixtures.FakeRunner(events)
    runner.scenario.collect_phase = lambda: "收集"
    runner.run(fixtures.make_ctx(), workload)
    out = capsys.readouterr().out
    order = ["── 资源创建 ──", "── 收集 ──", "── 清理收尾 ──"]
    pos = [out.index(x) for x in order]
    assert pos == sorted(pos), out
