#!/usr/bin/env python3
"""E-502：kvtest 收集链——pod map 命令、逐实例回拉、本地 partial reduce。"""
import pytest

from layers.c_run import fixtures
from moonperf.execution import map as map_mod

pytestmark = pytest.mark.layer

ENTRY = {"kind": "kvtest", "worker": "n1", "role": "writer", "iid": 1,
         "size": "8KB", "inst_dir": "/r/logs/w1/writer_i1_p9101",
         "log_base": "/r/logs/w1/writer_i1_p9101/kvab.i1_p9101.kvtest_8KB",
         "out_dir": "/r/logs/w1/writer_i1_p9101/kvtest_out/kvab.i1_p9101.kvtest_8KB",
         "log": "/r/logs/w1/writer_i1_p9101/kvab.i1_p9101.kvtest_8KB.log"}
PLAN = {"name": "kv", "remote_dir": "/r/scripts",
        "remote_log_dir": "/r/logs", "workers": ["n1"],
        "cfg": {"scenario": "pipeline", "protocol": "tcp",
                "warmup": {"duration": 3}}}


def _ctx(**over):
    ctx = fixtures.make_ctx(ts="T", ts_dir="/tmp/res", dry_run=False,
                            globals={"master_type": "http"},
                            cluster={"nodes": {"n1": {"ip": "10.0.0.1"}}})
    ctx.update(over)
    return ctx


def test_kvtest_map_builds_single_pass_command():
    d = fixtures.RecordingCDeploy(exec_result="")
    ctx = _ctx()
    ctx["_kvtest_start_epochs"] = {"8KB": 100.0}
    out = map_mod._kvtest_map(ctx, d, ENTRY, "/r/scripts", PLAN,
                              {"master_type": "http"}, digest_k=24)
    cmd = [c[2] for c in d.calls if c[0] == "exec"][0]
    assert "--kvtest-map-instance" in cmd
    assert "--kvtest-samples " + ENTRY["out_dir"] + "/latency_samples.csv" in cmd
    assert "--summary " + ENTRY["out_dir"] + "/summary.json" in cmd
    assert "--start-epoch 100.0" in cmd and "--warmup-s 3.0" in cmd
    assert "--digest-k 24" in cmd
    assert out == [ENTRY["log_base"] + ".stats.json",
                   ENTRY["log_base"] + ".csvstats.json"]


def test_pull_products_kvtest_per_instance_dirs():
    d = fixtures.RecordingCDeploy(exec_result="")
    map_mod._pull_products(_ctx(), PLAN, d, [ENTRY])
    calls = [c for c in d.calls if c[0] == "pull_files"]
    patterns = [c[1] for c in calls]
    assert ENTRY["inst_dir"] + "/*.stats.json" in patterns
    assert ENTRY["inst_dir"] + "/*.csvstats.json" in patterns
    assert ENTRY["inst_dir"] + "/*.trace.json" in patterns
    # 定向到实例所在 worker（不再遍历全部 pod 盲拉）
    assert all(c[3] == ENTRY["worker"] for c in calls)
    # 纯 kvtest 计划跳过扁平层通用 pattern（kvtest 产物在实例目录内）
    assert "/r/logs/*.stats.json" not in patterns


def test_pull_products_mixed_keeps_python_flat_pattern():
    d = fixtures.RecordingCDeploy(exec_result="")
    py_entry = {"worker": "n2", "log": "/r/logs/put.benchmark_c1_t2_1MB.log",
                "role": "writer", "size": "1MB"}
    map_mod._pull_products(_ctx(), PLAN, d, [ENTRY, py_entry])
    calls = [c for c in d.calls if c[0] == "pull_files"]
    kv_calls = [c for c in calls if c[1].startswith(ENTRY["inst_dir"])]
    flat_calls = [c for c in calls if not c[1].startswith(ENTRY["inst_dir"])]
    assert kv_calls and all(c[3] == ENTRY["worker"] for c in kv_calls)
    assert "/r/logs/*.stats.json" in [c[1] for c in flat_calls]
    assert all(c[3] is None for c in flat_calls)


def _kv_entries(n):
    return [dict(ENTRY, worker="n{}".format(i), iid=i,
                 log="/r/logs/i{}.log".format(i),
                 inst_dir="/r/logs/n{}".format(i),
                 log_base="/r/logs/n{}/kv.i{}".format(i, i))
            for i in range(n)]


def test_map_and_pull_parallel_fanout_and_summary(monkeypatch):
    """map 并行（fanout 读 utils.FANOUT_WORKERS）+ 耗时汇总行上屏。"""
    import threading
    import time as _time
    import utils

    monkeypatch.setattr(utils, "FANOUT_WORKERS", 4)
    active = {"now": 0, "max": 0}
    lock = threading.Lock()
    logs = []

    def fake_map(ctx, deploy, entry, scripts, plan, globals_cfg, digest_k):
        with lock:
            active["now"] += 1
            active["max"] = max(active["max"], active["now"])
        _time.sleep(0.05)
        with lock:
            active["now"] -= 1
        return [entry["log"] + ".stats.json"]

    monkeypatch.setattr(map_mod, "_kvtest_map", fake_map)
    monkeypatch.setattr(map_mod, "_pull_products", lambda *a, **k: None)
    monkeypatch.setattr(map_mod, "_kvtest_partial", lambda *a, **k: None)
    monkeypatch.setattr(map_mod, "log", lambda m: logs.append(m))
    out = map_mod.map_and_pull(_ctx(), PLAN, fixtures.RecordingCDeploy(),
                               _kv_entries(4))
    assert len(out) == 4
    assert active["max"] >= 2                  # 真并行（最多 4 路）
    assert any("kvtest 收集: 4 实例（fanout=4）" in m for m in logs), logs
    assert any("map+trace 完成: 4/4 实例" in m for m in logs), logs


def test_map_progress_line_emitted(monkeypatch):
    """进度行：done<total 且超过间隔时上屏 '收集进度: d/total 实例 (Ns)'。"""
    import utils
    monkeypatch.setattr(utils, "FANOUT_WORKERS", 2)
    monkeypatch.setattr(map_mod, "_PROGRESS_INTERVAL", 0.0)
    logs = []
    monkeypatch.setattr(map_mod, "_kvtest_map", lambda *a, **k: [])
    monkeypatch.setattr(map_mod, "_pull_products", lambda *a, **k: None)
    monkeypatch.setattr(map_mod, "_kvtest_partial", lambda *a, **k: None)
    monkeypatch.setattr(map_mod, "log", lambda m: logs.append(m))
    map_mod.map_and_pull(_ctx(), PLAN, fixtures.RecordingCDeploy(),
                         _kv_entries(4))
    prog = [m for m in logs if "收集进度:" in m]
    assert 1 <= len(prog) <= 3, logs
    assert all("/4 实例 (" in m for m in prog)
    assert not any("4/4 实例" in m for m in prog)


def test_kvtest_partial_builds_job(monkeypatch, capsys):
    jobs = []

    class Reducer:
        def run(self, job):
            jobs.append(job)

    monkeypatch.setattr(map_mod, "_script",
                        lambda name, filename: Reducer())
    ctx = _ctx()
    map_mod._kvtest_partial(ctx, PLAN, [ENTRY])
    assert len(jobs) == 1
    job = jobs[0]
    assert job["ds"] == "8KB"
    assert job["out"] == "/tmp/res/logs/kv/report/8KB/partial.json.gz"
    assert job["meta"]["engine"] == "kvtest"
    assert job["meta"]["deploy"] == "ssh"
    inst = job["instances"][0]
    assert inst["stats"] == "kvab.i1_p9101.kvtest_8KB.stats.json"
    assert inst["trace"] is None          # 本地没有 trace 产物时按缺省
    assert inst["role"] == "writer" and inst["iid"] == 1
    assert "partial reduce 完成: 1 组" in capsys.readouterr().out


def test_kvtest_partial_dry_run_noop():
    assert map_mod._kvtest_partial(_ctx(dry_run=True), PLAN, [ENTRY]) is None


def test_kvtest_trace_uses_flat_log_file_for_glog_dir():
    """glog 目录由 wrapper 紧贴真实 LOG_FILE 命名（run_kvtest.sh）；
    场景层把 log 覆盖为扁平名（_instance_log）后，trace 收集必须从
    entry["log"] 推导，不能再用实例目录 log_base 拼路径（找不到时静默空）。"""
    flat_log = ("/r/logs/kvtest_rank_smoke.benchmark_c1_t12_8MB."
                "reader_mc-pod-a_rNone_p9201.log")
    glog_dir = flat_log[:-len(".log")] + ".glog.d"
    info = glog_dir + "/mooncake_kvtest.INFO.20261216"
    entry = dict(ENTRY, log=flat_log)
    d = fixtures.RecordingCDeploy(exec_result=info)
    out = map_mod._kvtest_trace(_ctx(), d, entry, "/r/scripts", "python3", 0)
    cmds = [c[2] for c in d.calls if c[0] == "exec"]
    assert cmds[0].split()[1] == glog_dir
    assert "--log " + info in cmds[1]
    assert "--out " + ENTRY["log_base"] + ".trace.json" in cmds[1]
    assert out == [ENTRY["log_base"] + ".trace.json"]


def test_client_role_uses_union_op_library():
    """basic 的 client 单进程：put(upsert)/get(get_buffer) 均可收集。"""
    import logstats as ls
    assert ls.kvtest_role_ops("writer") == ls.KVTEST_WRITE_OPS
    assert ls.kvtest_role_ops("reader") == ls.KVTEST_READ_OPS
    client_ops = ls.kvtest_role_ops("client")
    assert "get_buffer" in client_ops and "upsert" in client_ops


def test_basic_map_does_not_double_cut_warmup():
    """basic 单角色：二进制样本已去预热，map 传 warmup=0 且起点后移。"""
    entry = dict(ENTRY, role="client", inst_dir="/r/logs/w1/reader_i0_p9201",
                 log_base="/r/logs/w1/reader_i0_p9201/kvab.i0_p9201.kvtest_8KB",
                 out_dir="/r/logs/w1/reader_i0_p9201/kvtest_out/"
                         "kvab.i0_p9201.kvtest_8KB",
                 log="/r/logs/w1/reader_i0_p9201/"
                     "kvab.i0_p9201.kvtest_8KB.log")
    plan = dict(PLAN, role="reader")
    d = fixtures.RecordingCDeploy(exec_result="")
    ctx = _ctx()
    ctx["_kvtest_start_epochs"] = {"8KB": 100.0}
    map_mod._kvtest_map(ctx, d, entry, "/r/scripts", plan,
                        {"master_type": "http"}, digest_k=24)
    cmd = [c[2] for c in d.calls if c[0] == "exec"][0]
    assert "--warmup-s 0.0" in cmd
    assert "--start-epoch 103.0" in cmd


def test_kvtest_partial_groups_basic_by_unit(monkeypatch):
    """basic 产物按 unit（c{c}_t{t}_{ds}）分组，meta 带 combo 客户端/线程。"""
    jobs = []

    class Reducer:
        def run(self, job):
            jobs.append(job)

    monkeypatch.setattr(map_mod, "_script",
                        lambda name, filename: Reducer())
    entry = dict(ENTRY, role="client", unit="c2_t4_8KB",
                 num_clients=2, num_threads=4,
                 log_base="/r/logs/w1/client_i0_p9101/"
                          "kvab.i0_p9101.kvtest_8KB")
    map_mod._kvtest_partial(_ctx(), PLAN, [entry])
    job = jobs[0]
    assert job["out"] == (
        "/tmp/res/logs/kv/report/c2_t4_8KB/partial.json.gz")
    assert job["ds"] == "8KB"
    assert job["meta"]["unit_clients"] == 2
    assert job["meta"]["unit_threads"] == 4


def test_kvtest_map_basic_start_epoch_keyed_by_unit():
    """basic 多 combo 同 size：/start epoch 按 unit 键记录与查找。"""
    entry = dict(ENTRY, role="client", unit="c2_t4_8KB",
                 log_base="/r/logs/w1/client_i0_p9101/"
                          "kvab.i0_p9101.kvtest_8KB",
                 out_dir="/r/logs/w1/client_i0_p9101/kvtest_out/"
                         "kvab.i0_p9101.kvtest_8KB")
    plan = dict(PLAN, role="writer")
    d = fixtures.RecordingCDeploy(exec_result="")
    ctx = _ctx()
    ctx["_kvtest_start_epochs"] = {"c2_t4_8KB": 200.0, "8KB": 100.0}
    map_mod._kvtest_map(ctx, d, entry, "/r/scripts", plan,
                        {"master_type": "http"}, digest_k=24)
    cmd = [c[2] for c in d.calls if c[0] == "exec"][0]
    assert "--start-epoch 203.0" in cmd and "--warmup-s 0.0" in cmd
