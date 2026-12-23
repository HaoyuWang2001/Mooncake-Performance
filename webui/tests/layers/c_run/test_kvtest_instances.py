#!/usr/bin/env python3
"""E-500：kvtest 实例载荷/key pool/store targets/artifact 坐标。"""
import pytest

from layers.c_run import fixtures
from moonperf.engines.kvtest import instances

pytestmark = pytest.mark.layer

CFG = {"scenario": "pipeline", "engine": "kvtest", "protocol": "tcp",
       "duration": 5, "batch_size": 1, "base_qps": 105,
       "writer": {"operation": "put", "count_per_node": 1, "port_base": 9101},
       "reader": {"operation": "get_buffer", "count_per_node": 1,
                  "port_base": 9201},
       "kvtest": {"key_pool_size": "auto", "local_port_base": 12345}}


def _ctx(**over):
    ctx = fixtures.make_ctx(
        ts="T", ts_dir="/tmp/res",
        globals={"store_total_size": "1GB", "master_type": "http",
                 "numa_bind": False},
        cluster_session={"SETUP_MASTER_ADDR": "10.0.0.1:9000",
                         "SETUP_METADATA_SERVER": "http://10.0.0.1:9000/meta"})
    ctx["cluster"] = {"nodes": {"n1": {"ip": "10.0.0.1"}}}
    ctx.update(over)
    return ctx


class NoBind:
    def bind(self, worker):
        return "", "", None


def test_store_targets_http_and_etcd():
    assert instances.store_targets(
        {"master_type": "http"},
        {"SETUP_MASTER_ADDR": "m:1", "SETUP_METADATA_SERVER": "http://m:1/x"}) \
        == ("http://m:1/x", "m:1")
    assert instances.store_targets(
        {"master_type": "etcd"},
        {"SETUP_ETCD_ENDPOINTS": "etcd://e:2379"}) \
        == ("etcd://e:2379", "etcd://e:2379")
    with pytest.raises(RuntimeError, match="etcd_endpoints"):
        instances.store_targets({"master_type": "etcd"}, {})


def test_key_budget_and_pool():
    plan = {"writer_threads": 2}
    cfg = dict(CFG, batch_size=2)
    # 1GB x 0.9 / (1MB x 1 writer) = 921 keys -> 向下取到 4 的倍数
    pool = instances.key_pool(cfg, {"store_total_size": "1GB"}, plan, 1,
                              1024 * 1024, "1MB")
    assert pool == 920 and pool % 4 == 0
    cfg0 = dict(CFG, kvtest={"key_pool_size": 0})
    assert instances.key_pool(cfg0, {}, {"writer_threads": 1}, 1, 1, "1MB") == 0
    cfg_bad = dict(CFG, kvtest={"key_pool_size": 3})
    with pytest.raises(RuntimeError, match="divisible"):
        instances.key_pool(cfg_bad, {}, {"writer_threads": 2}, 1, 1, "1MB")


def test_key_budget_requires_store():
    with pytest.raises(RuntimeError, match="store capacity"):
        instances.key_budget({"master_type": "http"}, 1, 1024, 1, "1MB")


def test_split_qps_and_instance_dir():
    assert instances.split_qps(105, 2, 0) == 53
    assert instances.split_qps(105, 2, 1) == 52
    assert instances.instance_dir("/r/logs", {"_pod": "pod-a"}, "writer",
                                  1, 9101) == \
        "/r/logs/pod-a/writer_i1_p9101"
    assert instances.instance_dir("/r/logs", {}, "reader", 0, 9201) == \
        "/r/logs/reader_i0_p9201"


def test_prepare_instances_builds_payload():
    plan = {
        "name": "pl", "cfg": CFG, "sizes": ["8KB"], "workers": ["n1"],
        "base": {"per_node_qps": 20, "total_qps": 20},
        "processes": [
            {"kind": "managed", "role": "writer", "iid": 0, "port": 9101,
             "local": 0, "slot": 0},
            {"kind": "managed", "role": "reader", "iid": 1, "port": 9201,
             "local": 0, "slot": 0},
        ],
    }
    instances.prepare_instances(_ctx(), plan, NoBind())
    w, r = plan["processes"]
    assert w["_qps"] == 20 and r["_qps"] == 0
    assert w["log"].endswith(".log") and w["cfg_file"].endswith(".json")
    assert w["_inst_dir"].endswith("writer_i0_p9101")
    assert w["payload"]
    assert w["_out_dir"].endswith("/kvtest_out/" + w["_base"])
    assert plan["binary"] == "mooncake_kvtest"


BASIC_CFG = {"scenario": "basic", "engine": "kvtest", "protocol": "tcp",
             "duration": 30, "warmup": {"duration": 3}, "batch_size": 1,
             "key_prefix": "mc_k8s_e2e_basic", "key_count": 1000,
             "target_qps": 20, "operation": "get_buffer",
             "reader": {"count_per_node": 1, "port_base": 9201,
                        "num_threads": 1, "operation": "get_buffer"},
             "kvtest": {"local_port_base": 12345}}


def _basic_plan(n=1, role="reader", **over):
    cfg = dict(BASIC_CFG, **over)
    port = 9101 if role == "writer" else 9201
    procs = [{"kind": "managed", "role": role, "iid": i, "port": port}
             for i in range(n)]
    return {"name": "kv", "role": role, "cfg": cfg, "sizes": ["8KB"],
            "workers": ["n1"], "processes": procs, "instances": procs}


def test_basic_instances_payload_and_key_split():
    import base64
    import json
    plan = _basic_plan(2)
    instances.prepare_instances(_ctx(), plan, NoBind())
    p0, p1 = plan["processes"]
    assert (p0["key_start"], p0["key_end"]) == (0, 500)
    assert (p1["key_start"], p1["key_end"]) == (500, 1000)
    assert p0["role"] == p1["role"] == "client"
    assert plan["binary"] == "mooncake_kvtest" and plan["key_count"] == 1000
    doc = json.loads(base64.b64decode(p0["payload"]))
    assert doc["mode"] == "basic" and doc["role"] == "client"
    assert doc["operation"] == "get_buffer"
    assert doc["key_start"] == 0 and doc["key_end"] == 500
    assert doc["target_qps"] == 10.0 and doc["duration"] == 30
    assert doc["warmup_duration"] == 3.0
    assert doc["start_paused"] is True and doc["num_threads"] == 1
    assert "nodes" not in doc and "notify_pipeline" not in doc
    assert "key_pool_size" not in doc
    assert p0["_out_dir"].endswith("/kvtest_out/" + p0["_base"])
    # 同步到各集合副本（instances 也带 client 角色）
    assert plan["instances"][0]["role"] == "client"
    assert plan["instances"][0]["payload"] == p0["payload"]


def test_basic_put_operation_maps_native_and_duration_gate():
    import base64
    import json
    plan = _basic_plan(
        1, role="writer", operation="put",
        writer={"count_per_node": 1, "port_base": 9101,
                "num_threads": 2, "operation": "put"})
    instances.prepare_instances(_ctx(), plan, NoBind())
    doc = json.loads(base64.b64decode(plan["processes"][0]["payload"]))
    assert doc["operation"] == "upsert" and doc["num_threads"] == 2
    bad = _basic_plan(1, duration=0)
    with pytest.raises(RuntimeError, match="duration > 0"):
        instances.prepare_instances(_ctx(), bad, NoBind())


def test_basic_instances_validate_key_count():
    assert instances._basic_key_range({"key_count": 4}, 1, 2) == (2, 4)
    with pytest.raises(RuntimeError, match="exceeds key_count"):
        instances._basic_key_range({"key_count": 2}, 0, 3)
    with pytest.raises(RuntimeError, match="outside"):
        instances._basic_key_range({"key_count": 4}, 4, 4)


def test_log_plan_summary_lines(monkeypatch):
    logs = []
    monkeypatch.setattr(instances, "log", lambda msg: logs.append(msg))
    cfg = dict(
        CFG, data_size=["8MB"], duration=30, warmup={"duration": 5},
        notify_count=10,
        writer={"operation": "put", "count_per_node": 2, "num_threads": 4,
                "port_base": 9101},
        reader={"operation": "get_buffer", "count_per_node": 2,
                "num_threads": 12, "port_base": 9201},
        kvtest={"key_pool_size": 256, "local_port_base": 12345})
    plan = {"name": "pl", "cfg": cfg, "sizes": ["8MB"], "node_count": 2,
            "writers": [{}, {}], "readers": [{}, {}],
            "base": {"per_node_qps": 105.0, "total_qps": 210.0}}
    instances.log_plan_summary(_ctx(), plan)
    assert logs[0] == (
        "[kvtest] params: N=2 writers=2 readers=2 notify_count=10 "
        "total_qps=210 per_node_qps=105.0 binary=mooncake_kvtest "
        "warmup=5.0s duration=30.0s health_timeout=120s sizes=8MB "
        "NUMA/bind=off")
    assert logs[1] == (
        "key pool: 8MB 256 keys/writer × 2 writers = 4.00 GiB "
        "(capacity source=configured)")


def test_log_plan_summary_k8s_numa_container(monkeypatch):
    logs = []
    monkeypatch.setattr(instances, "log", lambda msg: logs.append(msg))
    cfg = dict(CFG, data_size=["8MB"], duration=30,
               writer={"operation": "put", "count_per_node": 1},
               reader={"operation": "get_buffer", "count_per_node": 1},
               kvtest={"key_pool_size": 0})
    plan = {"name": "pl", "cfg": cfg, "sizes": ["8MB"], "node_count": 1,
            "writers": [{}], "readers": [{}],
            "base": {"per_node_qps": 105.0, "total_qps": 105.0}}
    instances.log_plan_summary(
        _ctx(deploy="k8s",
             cluster={"nodes": {"n1": {"ip": "10.0.0.1"}},
                      "_deploy": "k8s", "_controller": {"ip": "10.0.0.1"}}),
        plan)
    assert "NUMA/bind=off (container)" in logs[0]
    assert logs[1] == ("key pool: 8MB unbounded per writer "
                       "(key_pool_size=0)")


def test_prepare_instances_logs_instance_lines_to_detail_only(monkeypatch, tmp_path, capsys):
    """逐实例坐标行只进 benchmark.log（log_detail），控制台不逐行上屏。"""
    u = fixtures.utils_module
    logf = tmp_path / "benchmark.log"
    u.set_detail_log(str(logf))
    try:
        u.set_verbose(False)
        plan = {
            "name": "pl", "cfg": CFG, "sizes": ["8KB"], "workers": ["n1"],
            "base": {"per_node_qps": 20, "total_qps": 20},
            "processes": [
                {"kind": "managed", "role": "writer", "iid": 0,
                 "port": 9101, "local": 0, "slot": 0},
                {"kind": "managed", "role": "reader", "iid": 1,
                 "port": 9201, "local": 0, "slot": 0},
            ],
        }
        instances.prepare_instances(_ctx(), plan, NoBind())
        out = capsys.readouterr().out
        assert "[kvtest] i0 writer on" not in out
        assert "[kvtest] i1 reader on" not in out
        text = logf.read_text(encoding="utf-8")
        assert "[kvtest] i0 writer on n1: qps=20" in text
        assert "[kvtest] i1 reader on n1: qps=0" in text
        # basic 单客户端路径同规则
        bplan = _basic_plan(1)
        instances.prepare_instances(_ctx(), bplan, NoBind())
        out = capsys.readouterr().out
        assert "[kvtest] i0 client on" not in out
        assert "[kvtest] i0 client on n1: keys=[0,1000)" in \
            logf.read_text(encoding="utf-8")
    finally:
        u.set_verbose(False)
        u.close_detail_log()


def test_basic_instances_multi_window_prepare():
    """basic 配置面统一：params 矩阵 → 每 window c 实例×t 线程，键区间/
    端口/产物目录按 window 隔离（全局唯一 iid）。"""
    import base64
    import json
    from moonperf.engines.kvtest import plan as kv_plan
    from moonperf.scenarios import base as sb
    cfg = {
        "scenario": "basic", "engine": "kvtest", "protocol": "tcp",
        "operation": "put", "work_mode": "put",
        "data_size": ["8KB", "1MB"],
        "params": [{"num_clients": 2, "num_threads": 4},
                   {"num_clients": 1, "num_threads": 2}],
        "duration": 10, "warmup": {"duration": 0}, "key_count": 1000,
        "target_qps": 100, "batch_size": 1,
        "kvtest": {"port_base": 9101, "local_port_base": 12345},
    }
    base = sb.plan("basic", cfg)["base"]
    plan = kv_plan.single_role_plan(cfg, base, "writer")
    plan.update({"name": "kv", "remote_log_dir": "/r/logs",
                 "workers": ["n1"]})
    plan["processes"] = [dict(w, kind="managed", role="writer")
                         for w in plan["writers"]]
    instances.prepare_instances(_ctx(), plan, NoBind())
    inst = plan["instances"]
    assert len(inst) == 6
    assert [i["iid"] for i in inst] == list(range(6))
    # combo c=2：键均分 + 每实例线程/端口；target_qps 拆给 client
    d0 = json.loads(base64.b64decode(inst[0]["payload"]))
    d1 = json.loads(base64.b64decode(inst[1]["payload"]))
    assert (d0["key_start"], d0["key_end"]) == (0, 500)
    assert (d1["key_start"], d1["key_end"]) == (500, 1000)
    assert (d0["num_threads"], d1["num_threads"]) == (4, 4)
    assert (d0["target_qps"], d1["target_qps"]) == (50.0, 50.0)
    assert (inst[0]["_lhost_port"], inst[1]["_lhost_port"]) == (12345, 12346)
    # combo c=1：整段键空间 + 该 combo 线程数
    d2 = json.loads(base64.b64decode(inst[2]["payload"]))
    assert (d2["key_start"], d2["key_end"]) == (0, 1000)
    assert d2["num_threads"] == 2 and d2["target_qps"] == 100.0
    # 多 combo×size 的产物目录/基名唯一（全局 iid 隔离）
    assert len({i["_inst_dir"] for i in inst}) == 6
    assert len({i["_out_dir"] for i in inst}) == 6
    assert len({i["payload"] for i in inst}) == 6
    assert [i["size"] for i in inst] == [
        "8KB", "8KB", "8KB", "1MB", "1MB", "1MB"]
    assert [i["unit"] for i in inst] == [
        "c2_t4_8KB", "c2_t4_8KB", "c1_t2_8KB",
        "c2_t4_1MB", "c2_t4_1MB", "c1_t2_1MB"]
    assert all(i["role"] == "client" for i in inst)
