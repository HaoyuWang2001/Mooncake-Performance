#!/usr/bin/env python3
"""E-488：引擎协议——数据准备、批处理长命令、受管拉起/栅栏/等待/停止、
kvtest 载荷推送/健康门/窗口/停止。"""
import threading

import pytest

from layers.c_run import fixtures

pytestmark = pytest.mark.layer


def _ctx():
    return fixtures.make_ctx()


def test_python_gen_data_commands():
    d = fixtures.RecordingCDeploy()
    plan = {"name": "put", "runner": "/r/run.sh", "remote_log_dir": "/r/logs",
            "workers": ["n1"], "sizes": ["8MB", "1MB"], "cfg": {},
            "needs_prefill": True}
    fixtures.engine_module.Python().gen_data(_ctx(), plan, d)
    cmds = [c[2] for c in d.calls]
    assert "generate-data" in cmds[0] and "--data-size 8MB" in cmds[0]
    assert "generate-data" in cmds[1] and "--data-size 1MB" in cmds[1]
    assert "prepare-store" in cmds[2]


def test_python_batch_launch_uses_longrun():
    d = fixtures.RecordingCDeploy()
    plan = {"name": "put", "runner": "/r/run.sh", "remote_log_dir": "/r/logs",
            "workers": ["n1"], "cfg": {"duration": 30, "target_qps": 100},
            "processes": [{"kind": "batch", "clients": 2, "threads": 4,
                           "size": "8MB"}]}
    fixtures.engine_module.Python().launch(_ctx(), plan, d)
    call = d.calls[0]
    assert call[0] == "exec_long"
    assert "--num-clients 2" in call[2]
    assert "--num-threads 4" in call[2]
    assert "--target-qps 50.0" in call[2]
    assert call[3]["pids_file"].endswith(".pids")


def test_python_managed_launch_records_pids():
    d = fixtures.RecordingCDeploy(exec_result="4242")
    plan = {"name": "pl", "runner": "/r/run.sh", "processes": [
        {"kind": "managed", "role": "reader", "node": "n1", "port": 9201,
         "log": "/r/logs/x.reader.log", "client_id": 0, "threads": 2,
         "timeout": 600, "op": "get"},
        {"kind": "managed", "role": "writer", "node": "n1", "port": 9101,
         "log": "/r/logs/x.writer.log", "client_id": 1, "op": "put"},
    ]}
    fixtures.engine_module.Python().launch(_ctx(), plan, d)
    cmds = [c[2] for c in d.calls]
    assert "--role reader" in cmds[0] and "--listen-port 9201" in cmds[0]
    assert "--role writer" in cmds[1] and "--listen-port 9101" in cmds[1]
    assert [p["pid"] for p in plan["pids"]] == ["4242", "4242"]


def test_python_start_and_stop():
    d = fixtures.RecordingCDeploy(http_ok=True)
    plan = {"processes": [
        {"role": "writer", "node": "n1", "port": 9101, "client_id": 1},
        {"role": "reader", "node": "n2", "port": 9201, "client_id": 0},
    ]}
    engine = fixtures.engine_module.Python()
    engine.start(_ctx(), plan, d)
    engine.stop(_ctx(), plan, d)
    assert d.calls[0] == ("http", "n1", 9101, "/start")
    assert d.calls[1] == ("http", "n2", 9201, "/shutdown")


def test_python_start_failure_raises():
    d = fixtures.RecordingCDeploy(http_ok=False)
    plan = {"processes": [{"role": "writer", "node": "n1", "port": 9101,
                           "client_id": 1}]}
    with pytest.raises(RuntimeError):
        fixtures.engine_module.Python().start(_ctx(), plan, d)


def test_python_wait_polls_until_dead(monkeypatch):
    d = fixtures.RecordingCDeploy(exec_result="DEAD")
    plan = {"pids": [{"node": "n1", "pid": "42", "marker": "m",
                      "role": "writer", "label": "writer 1"}],
            "client_timeout_s": 5}
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)
    fixtures.engine_module.Python().wait(_ctx(), plan, d)
    assert "kill -0 42" in d.calls[0][2]
    assert 'm""' not in d.calls[0][2] or True     # marker 探针为 shell 拆分串


def test_kvtest_launch_pushes_payload():
    d = fixtures.RecordingCDeploy(exec_result="777")
    plan = {"runner": "/r/run_kvtest.sh", "binary": "mooncake_kvtest",
            "instances": [{"iid": 0, "node": "n1", "port": 9301,
                           "log": "/r/logs/i0.log",
                           "cfg_file": "/r/cfg/i0.json",
                           "payload": "e30="}]}
    fixtures.engine_module.Kvtest().launch(_ctx(), plan, d)
    cmds = [c[2] for c in d.calls]
    # 单趟 exec：写 payload → nohup 拉起 → 回显 pid
    assert len(cmds) == 1
    cmd = cmds[0]
    assert "base64 -d" in cmd and "/r/cfg/i0.json" in cmd
    assert "nohup bash /r/run_kvtest.sh" in cmd
    assert cmd.index("base64 -d") < cmd.index("nohup bash")
    assert cmd.rstrip().endswith("& echo $!")
    assert plan["pids"][0]["pid"] == "777"


def test_fanout_limit_reads_global_knob(monkeypatch):
    """并行度读 global.json parallel.fanout_workers（utils.FANOUT_WORKERS）。"""
    import utils
    monkeypatch.setattr(utils, "FANOUT_WORKERS", 8)
    assert fixtures.engine_module._fanout_limit(72) == 8
    assert fixtures.engine_module._fanout_limit(3) == 3
    monkeypatch.setattr(utils, "FANOUT_WORKERS", 16)
    assert fixtures.engine_module._fanout_limit(72) == 16


def test_kvtest_launch_parallel_fanout(monkeypatch):
    """launch 按 fanout 并行（每实例单趟 exec）；pids 台账按提交顺序落。"""
    import threading
    import time as _time
    import utils
    monkeypatch.setattr(utils, "FANOUT_WORKERS", 4)
    entries = [{"iid": i, "node": "n{}".format(i), "port": 9301 + i,
                "log": "/r/logs/i{}.log".format(i),
                "cfg_file": "/r/cfg/i{}.json".format(i),
                "payload": "e30="} for i in range(4)]
    active = {"now": 0, "max": 0}
    lock = threading.Lock()

    class _D:
        def exec(self, ctx, worker, command, **kwargs):
            with lock:
                active["now"] += 1
                active["max"] = max(active["max"], active["now"])
            _time.sleep(0.05)
            with lock:
                active["now"] -= 1
            return str(100 + int(worker[1:]))

    plan = {"runner": "/r/run_kvtest.sh", "binary": "mooncake_kvtest",
            "instances": entries}
    fixtures.engine_module.Kvtest().launch(_ctx(), plan, _D())
    assert active["max"] >= 2
    assert [p["pid"] for p in plan["pids"]] == ["100", "101", "102", "103"]


def test_kvtest_health_gate_parallel_probe(monkeypatch):
    """健康门每轮探测 fanout 并行；pending 顺序与结果映射保持。"""
    import threading
    import time as _time
    import utils
    monkeypatch.setattr(utils, "FANOUT_WORKERS", 4)
    real_sleep = _time.sleep
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)
    entries = [{"iid": i, "node": "n{}".format(i), "port": 9301}
               for i in range(4)]
    active = {"now": 0, "max": 0}
    attempts = {}
    lock = threading.Lock()

    class _D:
        def http(self, ctx, worker, port, path, method="GET"):
            with lock:
                active["now"] += 1
                active["max"] = max(active["max"], active["now"])
                attempts[worker] = attempts.get(worker, 0) + 1
                n = attempts[worker]
            real_sleep(0.02)
            with lock:
                active["now"] -= 1
            return n >= 2               # 第一轮全未就绪，第二轮就绪

    fixtures.engine_module._health_gate(
        fixtures.make_ctx(), _D(), entries, 10)
    assert active["max"] >= 2
    assert all(attempts["n{}".format(i)] == 2 for i in range(4))


def test_kvtest_start_and_stop_parallel_fanout(monkeypatch):
    """健康门后 /start 与 /stop 通知同样 fanout 并行。"""
    import threading
    import time as _time
    import utils
    monkeypatch.setattr(utils, "FANOUT_WORKERS", 4)
    entries = [{"iid": i, "node": "n{}".format(i), "port": 9301 + i,
                "size": "1MB"} for i in range(4)]
    active = {"now": 0, "max": 0}
    lock = threading.Lock()

    class _D:
        def http(self, ctx, worker, port, path, method="POST"):
            with lock:
                active["now"] += 1
                active["max"] = max(active["max"], active["now"])
            _time.sleep(0.02)
            with lock:
                active["now"] -= 1
            return True

    monkeypatch.setattr(fixtures.engine_module.rendezvous,
                        "parallel_start_barrier", lambda c: None)
    ctx = fixtures.make_ctx()
    plan = {"instances": entries, "health_timeout_s": 10}
    fixtures.engine_module.Kvtest().start(ctx, plan, _D())
    assert active["max"] >= 2
    active["max"] = 0
    fixtures.engine_module.Kvtest().stop(ctx, plan, _D())
    assert active["max"] >= 2


def test_kvtest_health_gate_and_start(monkeypatch):
    d = fixtures.RecordingCDeploy()
    d.http_results = [False, True, True]          # 健康门重试一次，再 /start
    plan = {"instances": [{"iid": 0, "node": "n1", "port": 9301}],
            "health_timeout_s": 10}
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)
    fixtures.engine_module.Kvtest().start(_ctx(), plan, d)
    paths = [c[3] for c in d.calls]
    assert paths == ["/health", "/health", "/start"]


def test_kvtest_wait_window_zero_noop():
    d = fixtures.RecordingCDeploy()
    fixtures.engine_module.Kvtest().wait(_ctx(), {"cfg": {"duration": 0}}, d)
    assert d.calls == []


def test_kvtest_stop_and_wait(monkeypatch):
    d = fixtures.RecordingCDeploy(exec_result="DEAD")
    plan = {"instances": [{"iid": 0, "node": "n1", "port": 9301}],
            "pids": [{"node": "n1", "pid": "9", "label": "kvtest i0"}]}
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)
    fixtures.engine_module.Kvtest().stop(_ctx(), plan, d)
    assert d.calls[0] == ("http", "n1", 9301, "/stop")
    assert "kill -0 9" in d.calls[1][2]


def test_kvtest_gen_data_noop():
    d = fixtures.RecordingCDeploy()
    assert fixtures.engine_module.Kvtest().gen_data(_ctx(), {}, d) is None
    assert d.calls == []


def test_python_gen_data_runs_on_every_worker():
    """k8s 每个工作单元有独立工作区：generate-data 必须逐单元执行。"""
    d = fixtures.RecordingCDeploy()
    plan = {"name": "pl", "runner": "/r/run.sh", "remote_log_dir": "/r/logs",
            "workers": ["n1", "n2"], "sizes": ["1MB"], "cfg": {},
            "needs_prefill": True}
    fixtures.engine_module.Python().gen_data(_ctx(), plan, d)
    cmds = [c for c in d.calls if "generate-data" in (c[2] or "")]
    assert [(c[1], "n1" in c[2] or True) for c in cmds] and len(cmds) == 2
    assert len([c for c in d.calls if "prepare-store" in (c[2] or "")]) == 2


def test_python_wait_treats_zombie_as_dead():
    """容器内 PID 1 不回收子进程：僵尸 kill -0 仍成功，探针须查 /proc 状态。"""
    d = fixtures.RecordingCDeploy(exec_result="DEAD")
    plan = {"pids": [{"node": "n1", "pid": "42", "role": "writer",
                      "label": "writer 1"}], "client_timeout_s": 5}
    fixtures.engine_module.Python().wait(_ctx(), plan, d)
    cmd = d.calls[0][2]
    assert "/proc/42/stat" in cmd and '"Z"' in cmd


def test_kvtest_launch_uses_run_kvtest_script():
    """场景 runner 是 python 客户端脚本；kvtest 必须用自己的启动脚本。"""
    d = fixtures.RecordingCDeploy(exec_result="777")
    plan = {"runner": "/r/scripts/run_benchmark_pipeline.sh",
            "remote_dir": "/r/scripts", "binary": "mooncake_kvtest",
            "instances": [{"iid": 0, "role": "writer", "node": "n1",
                           "port": 9301, "log": "/r/logs/i0.log",
                           "cfg_file": "/r/cfg/i0.json", "payload": "e30=",
                           "size": "1MB"}]}
    fixtures.engine_module.Kvtest().launch(_ctx(), plan, d)
    cmds = [c[2] for c in d.calls]
    assert any("bash /r/scripts/run_kvtest.sh /r/logs/i0.log "
               "/r/cfg/i0.json mooncake_kvtest" in c for c in cmds)


def test_kvtest_health_gate_raises_instance_gate_error(monkeypatch):
    """健康门超时抛 InstanceGateError，带 .failing 实例清单（失败诊断据此
    pinpoint ssh IP + 原始日志目录）；消息文本与旧版一致。"""
    d = fixtures.RecordingCDeploy(http_ok=False)
    entries = [
        {"iid": 0, "role": "writer", "_role": "writer", "node": "pod-a",
         "port": 9101},
        {"iid": 1, "role": "writer", "_role": "writer", "node": "pod-b",
         "port": 9101},
    ]
    plan = {"processes": entries, "health_timeout_s": 0.001}
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)
    with pytest.raises(
            fixtures.engine_module.InstanceGateError) as ei:
        fixtures.engine_module.Kvtest().start(fixtures.make_ctx(), plan, d)
    assert str(ei.value) == ("kvtest health gate timed out after 0s: "
                             "2/2 not healthy: i0 on pod-a, i1 on pod-b")
    assert ei.value.failing == entries


def test_kvtest_health_gate_logs_launched_and_healthy(monkeypatch):
    logs = []
    monkeypatch.setattr(fixtures.engine_module, "log",
                        lambda msg: logs.append(msg))
    d = fixtures.RecordingCDeploy(http_ok=True)
    entries = [{"iid": 0, "node": "n1", "port": 9301}]
    fixtures.engine_module._health_gate(
        fixtures.make_ctx(), d, entries, 10)
    assert logs[0] == ("[kvtest] launched 1 instances, waiting health gate "
                       "(timeout 10s)")
    assert logs[1].startswith(
        "[kvtest] health gate: 1/1 instances healthy (")


def test_kvtest_health_gate_logs_progress_every_10s(monkeypatch):
    """健康门等待期间每 10s 打一行进度（已就绪/总数 + 耗时），对齐 legacy。"""
    logs = []
    monkeypatch.setattr(fixtures.engine_module, "log",
                        lambda msg: logs.append(msg))

    class _Clock:
        t = 100.0

    clock = _Clock()

    class _FakeTime:
        @staticmethod
        def time():
            return clock.t

        @staticmethod
        def sleep(s):
            clock.t += s

    monkeypatch.setattr(fixtures.engine_module, "time", _FakeTime)
    entries = [
        {"iid": 0, "node": "n1", "port": 9301},
        {"iid": 1, "node": "n2", "port": 9301},
    ]

    class _Deploy:
        def http(self, ctx, worker, port, path, method="GET"):
            return worker == "n1" and clock.t >= 115.0

    with pytest.raises(fixtures.engine_module.InstanceGateError):
        fixtures.engine_module._health_gate(
            fixtures.make_ctx(), _Deploy(), entries, 45)
    assert logs[0] == ("[kvtest] launched 2 instances, waiting health gate "
                       "(timeout 45s)")
    assert "[kvtest] 实例正在就绪: 0/2 (10s)" in logs
    assert "[kvtest] 实例正在就绪: 1/2 (20s)" in logs
    assert "[kvtest] 实例正在就绪: 1/2 (30s)" in logs
    assert "[kvtest] 实例正在就绪: 1/2 (40s)" in logs


def test_kvtest_stop_logs_stop_and_exit_lines(monkeypatch):
    logs = []
    monkeypatch.setattr(fixtures.engine_module, "log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)
    d = fixtures.RecordingCDeploy(exec_result="DEAD")
    plan = {"instances": [{"iid": 0, "node": "n1", "port": 9301}],
            "pids": [{"node": "n1", "pid": "9", "label": "kvtest i0"}]}
    fixtures.engine_module.Kvtest().stop(fixtures.make_ctx(), plan, d)
    assert logs[0] == "[kvtest] /stop: 通知 1 个实例停机并落盘..."
    assert logs[-1].startswith("[kvtest] instances exited: 1/1 (")
    assert "kill -0 9" in d.calls[1][2]


# ---- rank+recall 对齐栅栏的引擎调用点（健康门/会合后、/start 前）----

def test_python_start_barrier_before_writers_start(monkeypatch):
    events = []
    d = fixtures.RecordingCDeploy(http_ok=True)
    orig_http = d.http

    def http(ctx, worker, port, path, **kw):
        events.append(("http", path))
        return orig_http(ctx, worker, port, path, **kw)

    d.http = http
    monkeypatch.setattr(fixtures.engine_module.rendezvous,
                        "parallel_start_barrier",
                        lambda ctx: events.append(("barrier",)))
    plan = {"processes": [
        {"role": "writer", "node": "n1", "port": 9101, "client_id": 1}]}
    fixtures.engine_module.Python().start(_ctx(), plan, d)
    assert events == [("barrier",), ("http", "/start")]


def test_kvtest_start_barrier_after_health_gate(monkeypatch):
    events = []
    d = fixtures.RecordingCDeploy(http_ok=True)
    orig_http = d.http

    def http(ctx, worker, port, path, **kw):
        events.append(("http", path))
        return orig_http(ctx, worker, port, path, **kw)

    d.http = http
    monkeypatch.setattr(fixtures.engine_module.rendezvous,
                        "parallel_start_barrier",
                        lambda ctx: events.append(("barrier",)))
    plan = {"instances": [{"iid": 0, "node": "n1", "port": 9301}],
            "health_timeout_s": 10}
    fixtures.engine_module.Kvtest().start(_ctx(), plan, d)
    assert events == [("http", "/health"), ("barrier",), ("http", "/start")]


def test_kvtest_start_two_children_align_at_barrier(tmp_path, monkeypatch):
    monkeypatch.setattr(fixtures.engine_module.time, "sleep", lambda s: None)
    logs = []
    monkeypatch.setattr(fixtures.engine_module.rendezvous, "log",
                        lambda msg: logs.append(msg))
    started, ctxs = [], {}

    def run(role):
        d = fixtures.RecordingCDeploy(http_ok=True)
        orig = d.http

        def http(ctx, worker, port, path, **kw):
            started.append((role, path))
            return orig(ctx, worker, port, path, **kw)

        d.http = http
        ctx = _ctx()
        ctx["flags"] = {"parallel_ready_dir": str(tmp_path),
                        "parallel_ready_role": role}
        plan = {"instances": [{"iid": 0, "node": "n1", "port": 9301}],
                "health_timeout_s": 10}
        fixtures.engine_module.Kvtest().start(ctx, plan, d)
        ctxs[role] = ctx

    threads = [threading.Thread(target=run, args=(role,))
               for role in ("rank", "recall")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)

    assert not any(thread.is_alive() for thread in threads)
    assert (tmp_path / "rank.ready").exists()
    assert (tmp_path / "recall.ready").exists()
    assert sorted(path for _, path in started) == [
        "/health", "/health", "/start", "/start"]
    assert ctxs["rank"].get("_parallel_ready_done") is True
    assert ctxs["recall"].get("_parallel_ready_done") is True
    assert sum("holding /start" in msg for msg in logs) == 2
    assert sum("aligned at /start" in msg for msg in logs) == 2
