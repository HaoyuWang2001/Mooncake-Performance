"""P0.5：dual 模式已移除（Q26/Q29/Q30）——拒绝测试 + 源码残留检查。

split 是唯一拓扑：
- pipeline 配置的 `client` 块 -> 显式 RuntimeError（不再被解释为 dual）；
- python 客户端 `--role both` -> argparse 拒绝；
- 编排器/客户端不再出现 dual 计划或角色日志路由。
"""
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import benchmark as bm  # noqa: E402

CLIENT = os.path.join(ROOT, "scripts", "mooncake_benchmark_client.py")


def _cfg(**over):
    cfg = {
        "scenario": "pipeline", "protocol": "tcp", "data_size": ["8MB"],
        "duration": 10, "base_qps": 10, "qps_multiple": 1, "notify_count": 1,
        "writer": {"count_per_node": 1},
        "reader": {"count_per_node": 1, "num_threads": 1},
    }
    cfg.update(over)
    return cfg


def test_pipeline_plan_rejects_client_block():
    with pytest.raises(RuntimeError) as ei:
        bm.pipeline_plan(_cfg(client={"count_per_node": 1,
                                      "port_base": 9301}))
    msg = str(ei.value)
    assert "client" in msg
    assert "writer" in msg and "reader" in msg


def test_pipeline_split_plan_has_no_dual_key():
    plan = bm.pipeline_plan(_cfg())
    assert "dual" not in plan
    assert plan["writers"] and plan["readers"]


def test_client_rejects_role_both():
    proc = subprocess.run(
        [sys.executable, CLIENT, "pipeline", "--role", "both"],
        cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert proc.returncode != 0
    out = proc.stderr + proc.stdout
    assert "invalid choice" in out.lower(), out[-400:]
    assert "both" in out


def test_no_dual_code_left():
    src = open(os.path.join(ROOT, "benchmark.py"), encoding="utf-8").read()
    client = open(CLIENT, encoding="utf-8").read()
    for needle in ('plan.get("dual")', '"dual": True', '"dual": False',
                   "_pipeline_dual", "--role both"):
        assert needle not in src, needle
        assert needle not in client, needle
    for needle in ("MC_READER_LOG", "_mark_reader_thread",
                   "_reader_log_handle", "--writer-operation",
                   "--reader-operation"):
        assert needle not in client, needle
