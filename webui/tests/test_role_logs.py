#!/usr/bin/env python3
"""两流分离（Python 输出 / client-glog）：MC_WRITER_LOG 路由。

- MC_WRITER_LOG 设置时：Python 输出（emit/log/RESULT/进度行）全部进该日志；
- OS 级 fd 1 保持给 C++ SDK glog（模拟 SDK 的 os.write(1,…) 必须出现在
  子进程 stdout 里且绝不落入角色日志）——这正是 runner `> <base>.glog`
  捕获的流；
- 不设置：回退 stdout（CLI 手工运行）；
- dual 已移除（Q29）：MC_READER_LOG / reader 标记 / 角色句柄不存在。
"""
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPTS = os.path.join(ROOT, "scripts")

DRIVER = r"""
import os, sys
sys.path.insert(0, {scripts!r})
import mooncake_benchmark_client as mc

mc.init_role_logs()
mc.unbuffer_stdio()
mc.emit("META", {{"k": 1}})
mc.log("hello writer")
sys.stdout.write("RESULT\twriter-line\n")
# simulate the C++ SDK writing its glog stream straight to OS fd 1
os.write(1, b"I20261112 101500.123456 999 fake.cc:42] sdk glog line\n")
"""


def _run(extra_env):
    with tempfile.TemporaryDirectory() as td:
        wlog = os.path.join(td, "x.writer.log")
        env = {k: v for k, v in os.environ.items() if k != "MC_WRITER_LOG"}
        env.update(extra_env(wlog))
        r = subprocess.run(
            [sys.executable, "-c", DRIVER.format(scripts=SCRIPTS)],
            capture_output=True, text=True, env=env, timeout=60)
        w = open(wlog, encoding="utf-8").read() if os.path.exists(wlog) else ""
        return r, w


def test_writer_log_routing_and_clean_fd1():
    r, w = _run(lambda wlog: {"MC_WRITER_LOG": wlog})
    assert r.returncode == 0, r.stderr
    # writer log: META + progress + RESULT, NO glog
    assert '"k": 1' in w and "hello writer" in w and "RESULT\twriter-line" in w
    assert "sdk glog line" not in w
    # fd 1 (captured as .glog by the runner) carries ONLY the SDK stream
    assert r.stdout.strip() == (
        "I20261112 101500.123456 999 fake.cc:42] sdk glog line")
    assert "hello" not in r.stdout and "RESULT" not in r.stdout


def test_no_env_falls_back_to_stdout():
    r, w = _run(lambda wlog: {})
    assert r.returncode == 0, r.stderr
    assert "hello writer" in r.stdout and "RESULT\twriter-line" in r.stdout
    assert w == ""


def test_dual_logging_removed():
    src = open(os.path.join(SCRIPTS, "mooncake_benchmark_client.py"),
               encoding="utf-8").read()
    assert "class _RoleStdout" in src
    assert "def init_role_logs" in src
    assert "MC_WRITER_LOG" in src
    for gone in ("MC_READER_LOG", "_mark_reader_thread",
                 "_reader_log_handle", "mark_reader"):
        assert gone not in src, gone


def test_runners_redirect_three_streams():
    """Runner 脚本：fd1+fd2 -> glog 文件；Python 走 MC_WRITER_LOG。"""
    pipe = open(os.path.join(SCRIPTS, "run_benchmark_pipeline.sh"),
                encoding="utf-8").read()
    basic = open(os.path.join(SCRIPTS, "run_benchmark_basic.sh"),
                 encoding="utf-8").read()
    assert 'export MC_WRITER_LOG="${MC_WRITER_LOG:-$LOG_FILE}"' in pipe
    assert 'GLOG="${MC_GLOG_FILE:-${LOG_FILE%.log}.glog}"' in pipe
    assert '> "$GLOG" 2>&1' in pipe
    # basic: per-client split + glog merge + single/stage split
    assert 'MC_WRITER_LOG="$LOG_DIR/client.$i.log"' in basic
    assert '> "$LOG_DIR/client.$i.glog" 2>&1 &' in basic
    assert ': > "$LOG_FILE.glog"' in basic
    assert 'MC_WRITER_LOG="$LOG_FILE"' in basic
    assert '> "$LOG_FILE.glog" 2>&1 &' in basic
