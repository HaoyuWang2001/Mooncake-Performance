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
