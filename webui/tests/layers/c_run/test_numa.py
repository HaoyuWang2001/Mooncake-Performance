#!/usr/bin/env python3
"""E-501：NUMA 绑定——策略/拓扑/切片/前缀与容器跳过。"""
import pytest

from layers.c_run import fixtures
from moonperf.execution import numa

pytestmark = pytest.mark.layer


def test_policy_and_cpu_lists():
    assert numa.resolve_policy({"numa_membind": "preferred"}, {}) == \
        ("preferred", False)
    with pytest.raises(RuntimeError, match="numa_membind"):
        numa.resolve_policy({"numa_membind": "x"}, {})
    assert numa.parse_cpu_list("0-3,7") == {0, 1, 2, 3, 7}
    assert numa.fmt_cpu_list({0, 1, 2, 3, 7}) == "0-3,7"


def test_binding_spec_shard_and_exclude():
    assert numa.binding_spec("0-3", "", 0, 0) == "0-3"
    assert numa.binding_spec("0-3", "0-1", 0, 0) == "2-3"
    assert numa.binding_spec("0-3", "", 1, 1) == "1"
    with pytest.raises(RuntimeError, match="empty"):
        numa.binding_spec("0-1", "0-1", 0, 0)


def test_launch_prefix_modes():
    assert numa.launch_prefix("membind", 1, "2-3") == \
        "numactl --physcpubind=2-3 --membind=1"
    assert numa.launch_prefix("preferred", 1, "2-3") == \
        "numactl --physcpubind=2-3 --preferred=1"
    assert numa.launch_prefix("off", 1, "2-3") == "numactl --physcpubind=2-3"


def test_explicit_k8s_node():
    cfg = {"kvtest": {"numa_bindings": [0, 1]}}
    assert numa.explicit_k8s_node(cfg, {"local": 1}, "writer") == 1
    # pair form (one writer+reader binding per client pod)
    pair = {"kvtest": {"numa_bindings": [{"writer": 0, "reader": 1}]}}
    assert numa.explicit_k8s_node(pair, {"local": 0}, "writer") == 0
    assert numa.explicit_k8s_node(pair, {"local": 0}, "reader") == 1
    with pytest.raises(RuntimeError, match="must define"):
        numa.explicit_k8s_node(
            {"kvtest": {"numa_bindings": [{"writer": 0}]}},
            {"local": 0}, "reader")
    assert numa.explicit_k8s_node({}, {"local": 1}, "writer") is None
    with pytest.raises(RuntimeError, match="no mapping"):
        numa.explicit_k8s_node(cfg, {"local": 5}, "reader")


class FakeDeploy:
    def __init__(self, ok=True):
        self.ok = ok
        self.calls = []

    def exec(self, ctx, worker, cmd, **kw):
        self.calls.append((worker, cmd))
        if "command -v numactl" in cmd:
            return "OK" if self.ok else "MISSING"
        return "node0 0-3\nnode1 4-7"


def _ctx(enabled=True):
    ctx = fixtures.make_ctx(
        globals={"numa_bind": enabled},
        cluster={"nodes": {"n1": {"ip": "10.0.0.1"}}})
    return ctx


def test_binder_round_robin_nodes(monkeypatch):
    monkeypatch.setattr(numa, "node_exclude", lambda c, n: "")
    d = FakeDeploy()
    b = numa.Binder(_ctx(), {}, {}, d)
    assert b.bind("n1") == ("numactl --physcpubind=0-3 --membind=0 ", "0-3", 0)
    assert b.bind("n1") == ("numactl --physcpubind=4-7 --membind=1 ", "4-7", 1)
    assert b.bind("n1")[1] == "0-3"          # 轮转回 node0


def test_binder_container_skips():
    d = FakeDeploy()
    ctx = _ctx()
    ctx["cluster"]["nodes"]["pod-a"] = {"_pod": "pod-a"}
    b = numa.Binder(ctx, {}, {}, d)
    assert b.bind("pod-a") == ("", "", None)
    assert d.calls == []


def test_binder_disabled_and_dry():
    d = FakeDeploy()
    assert numa.Binder(_ctx(), {"numa_bind": False}, {}, d).bind("n1") == \
        ("", "", None)
    dry = _ctx()
    dry["dry_run"] = True
    assert numa.Binder(dry, {}, {}, d).bind("n1") == ("", "", None)
    assert d.calls == []
