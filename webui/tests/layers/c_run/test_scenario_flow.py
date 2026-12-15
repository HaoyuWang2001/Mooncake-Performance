#!/usr/bin/env python3
"""E-489：场景执行收口——8 格全序列 golden（真实三轴 + 记录式部署）、
钩子、清库时机、受管窗口。"""
import pytest

from layers.c_run import fixtures, surface

pytestmark = pytest.mark.layer

BASIC_CFG = {
    "scenario": "basic",
    "protocol": "tcp",
    "data_size": ["1MB"],
    "params": [{"num_clients": 1, "num_threads": 2}],
    "operation": "put",
    "writer": {"count_per_node": 1, "port_base": 9101},
    "reader": {"count_per_node": 1, "port_base": 9201, "num_threads": 1},
    "duration": 1,
}

PIPE_CFG = {
    "scenario": "pipeline",
    "writer_and_reader_in_one_pod": False,
    "protocol": "tcp",
    "data_size": ["1MB"],
    "base_qps": 100,
    "qps_multiple": 1,
    "writer": {"count_per_node": 1, "port_base": 9101},
    "reader": {"count_per_node": 1, "port_base": 9201, "num_threads": 1},
    "duration": 0,
}


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)


def _ctx():
    return fixtures.make_ctx(
        ts="T", ts_dir="/tmp/res",
        globals={"remote_dir": "/r", "remote_results_dir": "/r/res",
                 "numa_bind": False, "store_total_size": "1GB",
                 "master_type": "http"},
        cluster_session={"SETUP_MASTER_ADDR": "10.0.0.1:9000"})


def _run(engine, scenario, deploy, cfg):
    workload = {"engine": engine, "scenario": scenario, "deploy": deploy,
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    runner = surface.runner_for(workload)
    rec = fixtures.RecordingCDeploy(exec_result="123")
    runner.deploy = rec
    ctx = _ctx()
    ctx["deploy"] = deploy
    outcome = runner.run(ctx, workload)
    return rec, outcome, ctx


def _http_paths(rec):
    return [c[3] for c in rec.calls if c[0] == "http"]


def _cmds(rec):
    return [c[2] for c in rec.calls if c[0] in ("exec", "exec_long")]


def test_golden_python_ssh_basic():
    rec, outcome, _ctx = _run("python", "basic", "ssh", BASIC_CFG)
    assert rec.events[0] == "create_workers"
    assert "upload_files" in rec.events
    assert rec.events.count("remove_keys:pre-run") == 1
    assert rec.events.count("remove_keys:config-end") == 1
    cmds = _cmds(rec)
    assert any("generate-data" in c for c in cmds)
    assert any("--num-clients 1" in c for c in cmds)
    assert any("--num-threads 2" in c for c in cmds)
    assert outcome.sweep_target["worker"] == "n1"


def test_golden_python_ssh_pipeline():
    rec, outcome, _ctx = _run("python", "pipeline", "ssh", PIPE_CFG)
    assert rec.events.count("remove_keys:pre-run") == 1
    cmds = _cmds(rec)
    assert any("--role reader" in c for c in cmds)
    assert any("--role writer" in c for c in cmds)
    paths = _http_paths(rec)
    assert "/start" in paths and "/shutdown" in paths
    assert outcome.sweep_target["worker"] == "n1"


def test_golden_kvtest_ssh_basic():
    rec, outcome, _ctx = _run("kvtest", "basic", "ssh", BASIC_CFG)
    assert rec.events.count("remove_keys:pre-run") == 1
    cmds = _cmds(rec)
    assert any("nohup" in c for c in cmds)
    paths = _http_paths(rec)
    assert "/health" in paths and "/start" in paths and "/stop" in paths


def test_golden_kvtest_ssh_pipeline():
    rec, outcome, _ctx = _run("kvtest", "pipeline", "ssh", PIPE_CFG)
    cmds = _cmds(rec)
    assert any("nohup" in c for c in cmds)
    paths = _http_paths(rec)
    assert "/health" in paths and "/start" in paths and "/stop" in paths


def test_golden_eight_cells_run_to_outcome():
    for engine in ("python", "kvtest"):
        for scenario in ("basic", "pipeline"):
            for deploy in ("ssh", "k8s"):
                cfg = BASIC_CFG if scenario == "basic" else PIPE_CFG
                rec, outcome, _ctx = _run(engine, scenario, deploy, cfg)
                assert outcome.name == "w1"
                assert outcome.has_artifacts is True
                assert "remove_keys:config-end" in rec.events
                assert outcome.sweep_target is not None


def test_window_hooks_fire():
    events = []
    workload = {"engine": "python", "scenario": "basic", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": BASIC_CFG}}
    runner = surface.runner_for(workload)
    rec = fixtures.RecordingCDeploy(exec_result="123")
    runner.deploy = rec
    ctx = _ctx()
    ctx["on_window_end"] = lambda w: events.append(("end", w["size"]))
    ctx["on_measure_start"] = lambda w: events.append(("start", w["size"]))
    runner.run(ctx, workload)
    assert events == [("start", "1MB"), ("end", "1MB")]


def test_basic_plan_params_relaxation():
    """实例形态（operation 声明）params 可缺省；批处理形态仍强制显式。"""
    from moonperf.scenarios.basic import scenario as basic
    p = basic.plan({"operation": "get_buffer", "data_size": ["8KB"],
                    "reader": {"count_per_node": 2, "num_threads": 4,
                               "port_base": 9201}})
    assert p["combos"] == [(2, 4)] and p["role"] == "reader"
    with pytest.raises(Exception, match="empty run matrix"):
        basic.plan({"data_size": ["8KB"]})
    p = basic.plan({"data_size": ["1MB"],
                    "params": [{"num_clients": 2, "num_threads": 3}]})
    assert p["combos"] == [(2, 3)] and p["role"] is None


def test_golden_kvtest_basic_reader_prefills_before_start():
    """basic reader：/start 前先跑一次性 prefill（get 族数据由编排器准备）。"""
    cfg = dict(BASIC_CFG, operation="get_buffer", duration=0.2,
               warmup={"duration": 0},
               reader={"count_per_node": 1, "port_base": 9201,
                       "num_threads": 1, "operation": "get_buffer"})
    workload = {"engine": "kvtest", "scenario": "basic", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    runner = surface.runner_for(workload)
    rec = fixtures.RecordingCDeploy(exec_result="0")
    runner.deploy = rec
    ctx = _ctx()
    ctx["deploy"] = "ssh"
    outcome = runner.run(ctx, workload)
    cmds = _cmds(rec)
    prefill = [c for c in cmds if ".prefill." in c and "run_kvtest.sh" in c]
    assert len(prefill) == 1
    assert ".prefill.1MB" in prefill[0]
    paths = _http_paths(rec)
    assert "/health" in paths and "/start" in paths and "/stop" in paths
    assert outcome.sweep_target is not None
    assert rec.events.count("remove_keys:config-end") == 1


def test_kvtest_pipeline_log_alignment(capsys):
    """新架构控制台日志对齐旧契约：参数/键池汇总 + 阶段分隔线顺序。"""
    _run("kvtest", "pipeline", "ssh", PIPE_CFG)
    out = capsys.readouterr().out
    order = ["[kvtest] params:", "key pool:", "── 资源创建 ──",
             "── 清库 remove-keys ──", "── 启动实例 ──",
             "── 测量 ──", "── 收集 ──", "── 清理收尾 ──"]
    pos = [out.index(x) for x in order]
    assert pos == sorted(pos), out
    assert "sizes=1MB" in out
    assert "NUMA/bind=off" in out
