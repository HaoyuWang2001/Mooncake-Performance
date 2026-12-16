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
    patterns = [c[1] for c in d.calls if c[0] == "pull_files"]
    assert ENTRY["inst_dir"] + "/*.stats.json" in patterns
    assert ENTRY["inst_dir"] + "/*.csvstats.json" in patterns
    assert "/r/logs/*.stats.json" in patterns        # python 通用模式仍在


def test_kvtest_partial_builds_job(monkeypatch):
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
