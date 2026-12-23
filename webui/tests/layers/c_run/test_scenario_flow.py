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
    "client_node": "n1",
    "duration": 1,
    "kvtest": {"port_base": 9101, "local_port_base": 12345},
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
    "duration": 0.01,                # pipeline 预检要求 duration > 0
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
    """basic 配置面统一：params 必填（两引擎同规则），操作定角色。"""
    from moonperf.scenarios.basic import scenario as basic
    p = basic.plan({"operation": "get_buffer", "data_size": ["8KB"],
                    "params": [{"num_clients": 2, "num_threads": 4}]})
    assert p["combos"] == [(2, 4)] and p["role"] == "reader"
    with pytest.raises(Exception, match="requires params"):
        basic.plan({"operation": "put", "data_size": ["8KB"]})
    with pytest.raises(Exception, match="writer"):
        basic.plan({
            "operation": "put", "data_size": ["8KB"],
            "params": [{"num_clients": 2, "num_threads": 3}],
            "writer": {"count_per_node": 1, "port_base": 9101}})
    with pytest.raises(Exception, match="params"):
        basic.plan({
            "operation": "put", "data_size": ["8KB"],
            "params": [{"num_clients": 2, "num_threads": 3}],
            "num_clients": 1})


def test_golden_kvtest_basic_reader_prefills_before_start():
    """basic reader：/start 前先跑一次性 prefill（get 族数据由编排器准备）。"""
    cfg = dict(BASIC_CFG, operation="get_buffer", duration=0.2,
               warmup={"duration": 0},
               params=[{"num_clients": 1, "num_threads": 1}],
               kvtest={"port_base": 9201, "local_port_base": 12345})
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
    for name in ("资源创建", "清库 remove-keys", "启动实例", "测量",
                 "收集", "清理收尾"):
        assert "{}完成:".format(name) in out, out


# ---- E-518：worker 节点集 → 计划 N；多角色预检；运行期真实计数 ----------------

def test_pipeline_plan_scales_from_worker_nodes():
    """N 取 B 解析的 worker_nodes（k8s 通道无 cluster.nodes 时不再是 1）。"""
    cfg = dict(PIPE_CFG, duration=10)
    workload = {"engine": "python", "scenario": "pipeline", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    runner = surface.runner_for(workload)
    rec = fixtures.RecordingCDeploy(exec_result="123")
    runner.deploy = rec
    ctx = _ctx()
    ctx["deploy"] = "ssh"
    ctx["worker_nodes"] = ["n1", "n2", "n3"]
    seen = {}
    ctx["on_workload_end"] = lambda _c, _w, plan, _r: seen.update(plan)
    runner.run(ctx, workload)
    assert seen["node_count"] == 3
    assert len(seen["writers"]) == 3 and len(seen["readers"]) == 3
    assert [w["slot"] for w in seen["writers"]] == [0, 1, 2]
    assert cfg["_writer_count"] == 3 and cfg["_reader_count"] == 3
    assert cfg["_kvtest_nodes"] == 3


def test_kvtest_pipeline_plan_scales_from_worker_nodes():
    """kvtest one-pod 拓扑同源：clients/writers/readers = cpn × N。"""
    cfg = {
        "scenario": "pipeline", "engine": "kvtest",
        "writer_and_reader_in_one_pod": True,
        "protocol": "tcp", "data_size": ["1MB"], "base_qps": 105,
        "qps_multiple": 1, "notify_count": 4, "batch_size": 1,
        "writer": {"operation": "put", "count_per_node": 2,
                   "port_base": 9101},
        "reader": {"operation": "get_buffer", "count_per_node": 2,
                   "port_base": 9201, "num_threads": 1},
        "duration": 0.01,
    }
    workload = {"engine": "kvtest", "scenario": "pipeline", "deploy": "k8s",
                "workload": {"name": "w1", "path": "", "cfg": cfg},
                "cluster": {"nodes": {}}}
    runner = surface.runner_for(workload)
    runner.deploy = fixtures.RecordingCDeploy(exec_result="123")
    ctx = _ctx()
    ctx["deploy"] = "k8s"
    ctx["worker_nodes"] = ["n1", "n2", "n3"]
    seen = {}
    ctx["on_workload_end"] = lambda _c, _w, plan, _r: seen.update(plan)
    runner.run(ctx, workload)
    assert seen["node_count"] == 3
    assert len(seen["clients"]) == 6
    assert len(seen["writers"]) == 6 and len(seen["readers"]) == 6
    assert cfg["_writer_count"] == 6 and cfg["_reader_count"] == 6
    assert cfg["_kvtest_nodes"] == 3


def test_runner_plan_stage_rejects_notify_count_exceeding_readers():
    """多角色预检：notify_count > readers 在 plan 段失败（建资源前）。"""
    cfg = dict(PIPE_CFG, duration=10, notify_count=5)
    workload = {"engine": "python", "scenario": "pipeline", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    runner = surface.runner_for(workload)
    rec = fixtures.RecordingCDeploy(exec_result="123")
    runner.deploy = rec
    ctx = _ctx()
    ctx["worker_nodes"] = ["n1", "n2"]
    with pytest.raises(surface.ScenarioFailed) as ei:
        runner.run(ctx, workload)
    assert ei.value.stage == "plan"
    assert "notify_count=5 exceeds reader count 2" in str(ei.value.cause)
    assert "create_workers" not in rec.events


def test_runner_plan_stage_requires_positive_duration():
    """pipeline 预检要求 duration > 0（legacy validate_multi_role_plan 同款）。"""
    cfg = dict(PIPE_CFG, duration=0)
    workload = {"engine": "python", "scenario": "pipeline", "deploy": "ssh",
                "workload": {"name": "w1", "path": "", "cfg": cfg}}
    runner = surface.runner_for(workload)
    rec = fixtures.RecordingCDeploy(exec_result="123")
    runner.deploy = rec
    with pytest.raises(surface.ScenarioFailed) as ei:
        runner.run(_ctx(), workload)
    assert ei.value.stage == "plan"
    assert "duration > 0" in str(ei.value.cause)
    assert "create_workers" not in rec.events


def test_kvtest_basic_params_matrix_windows():
    """basic params 矩阵：逐 combo×size window 顺序执行（c 实例×t 线程）。"""
    cfg = dict(BASIC_CFG, operation="put", work_mode="put",
               data_size=["8KB"], duration=0.01,
               warmup={"duration": 0},
               params=[{"num_clients": 2, "num_threads": 1},
                       {"num_clients": 1, "num_threads": 2}])
    rec, outcome, ctx = _run("kvtest", "basic", "ssh", cfg)
    nohup = [c for c in _cmds(rec) if "nohup" in c]
    assert len(nohup) == 3                       # window1: 2 instances + window2: 1
    assert sum("benchmark_c2_t1_8KB" in c for c in nohup) == 2
    assert sum("benchmark_c1_t2_8KB" in c for c in nohup) == 1
    assert any("p9101" in c for c in nohup)
    assert any("p9102" in c for c in nohup)
    paths = _http_paths(rec)
    assert paths.count("/health") == 3
    assert paths.count("/start") == 3
    assert paths.count("/stop") == 3
    epochs = ctx.get("_kvtest_start_epochs") or {}
    assert "c2_t1_8KB" in epochs and "c1_t2_8KB" in epochs
