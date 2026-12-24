"""Issue #57: python 引擎 basic 批处理子例必须按各自 data_size 运行。

历史缺陷：``Python.gen_data`` 对每个 size 顺序调用 ``generate-data``，
而 ``value.bin`` 只按 scenario 分目录，后一个 size 覆盖前一个；benchmark
命令又不带 ``--data-size``，客户端用 ``len(value.bin)`` 当 data_size——
于是 4KB~8MB 矩阵所有子例实际都按列表最后一项（8MB）跑。
"""
import importlib.util
import os
import sys
from types import SimpleNamespace

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import pytest  # noqa: E402

from layers.c_run import fixtures  # noqa: E402

pytestmark = pytest.mark.benchmark


def _load_client():
    path = os.path.join(ROOT, "scripts", "mooncake_benchmark_client.py")
    spec = importlib.util.spec_from_file_location("mooncake_benchmark_client", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_python_batch_launch_passes_data_size():
    """每个 batch 子例的 benchmark 命令必须显式携带 --data-size。"""
    d = fixtures.RecordingCDeploy()
    plan = {"name": "put", "runner": "/r/run.sh", "remote_log_dir": "/r/logs",
            "workers": ["n1"], "cfg": {},
            "processes": [
                {"kind": "batch", "clients": 1, "threads": 1, "size": "4KB"},
                {"kind": "batch", "clients": 1, "threads": 1, "size": "8MB"},
            ]}
    fixtures.engine_module.Python().launch(_ctx(), plan, d)
    cmds = [c[2] for c in d.calls]
    assert "--data-size 4KB" in cmds[0]
    assert "--data-size 8MB" in cmds[1]


def _ctx():
    return fixtures.make_ctx()


def _args(data_size, scenario="put", operation="put", key_count=2):
    return SimpleNamespace(
        remote_data_dir="/tmp/nonexistent_mc_data",
        scenario=scenario, key_prefix="mc_bench", key_count=key_count,
        key_start=0, key_end=None, num_threads=1, data_size=data_size,
        data_seed=42, batch_size=1, put_ratio=0.5, duration=0,
        protocol="tcp", client_id=1, warmup="false", target_qps=0,
        operation=operation)


def test_benchmark_uses_requested_data_size_not_value_bin(monkeypatch):
    """value.bin 是最后一个 size（8MB）时，--data-size 4KB 仍按 4KB 跑。"""
    client = _load_client()
    value_bin = client.make_value(8 * 1024 * 1024, 42)
    monkeypatch.setattr(client, "load_value", lambda *a, **k: value_bin)
    monkeypatch.setattr(client, "make_store", lambda args: object())
    seen = []
    monkeypatch.setattr(
        client, "_run_thread",
        lambda args, store, keys, value, results, deadline=None, ctx=None:
            seen.append(len(value)))
    summaries = []
    monkeypatch.setattr(client, "emit",
                        lambda tag, payload: summaries.append((tag, payload)))
    args = _args("4KB")
    client.cmd_benchmark(args, object())
    assert seen == [4 * 1024]
    summary = [p for t, p in summaries if t == "SUMMARY"][0]
    assert summary["data_size"] == 4 * 1024


def test_prepare_store_uses_requested_data_size(monkeypatch):
    """按 size 预填充 get 场景：prepare-store 也必须按 --data-size 写。"""
    client = _load_client()
    value_bin = client.make_value(8 * 1024 * 1024, 42)
    monkeypatch.setattr(client, "load_value", lambda *a, **k: value_bin)
    monkeypatch.setattr(client, "_remove_all_checked", lambda *a, **k: (1, 0))
    put_sizes = []

    class FakeStore:
        def batch_is_exist(self, keys):
            return [0] * len(keys)

        def put(self, key, value):
            put_sizes.append(len(value))
            return 0

    args = _args("4KB", scenario="get", operation="get", key_count=2)
    client.cmd_prepare_store(args, FakeStore())
    assert put_sizes == [4 * 1024, 4 * 1024]


def test_batch_windows_prefill_per_size():
    """get 场景每个 data_size 窗口前按该 size 重新预填充。"""
    d = fixtures.RecordingCDeploy()
    ctx = _ctx()
    plan = {
        "name": "get", "runner": "/r/run.sh", "remote_log_dir": "/r/logs",
        "workers": ["n1"], "cfg": {}, "needs_prefill": True,
        "processes": [
            {"kind": "batch", "clients": 1, "threads": 1, "size": "4KB"},
            {"kind": "batch", "clients": 1, "threads": 1, "size": "4KB"},
            {"kind": "batch", "clients": 1, "threads": 1, "size": "8MB"},
        ],
    }
    from moonperf.execution import scenario as scenario_mod
    engine = fixtures.engine_module.Python()
    scenario_mod._execute_batch_windows(ctx, plan, engine, d)
    prefill = [c[2] for c in d.calls if "prepare-store" in (c[2] or "")]
    assert len(prefill) == 2
    assert "--data-size 4KB" in prefill[0]
    assert "--data-size 8MB" in prefill[1]
    bench = [c[2] for c in d.calls if "benchmark" in (c[2] or "")]
    assert len(bench) == 3
    assert "--data-size 4KB" in bench[0]
    assert "--data-size 8MB" in bench[2]
