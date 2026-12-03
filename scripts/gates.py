#!/usr/bin/env python3
"""阶段门槛（Q11/Q38）：一次跑完架构边界 + 格契约 + 全量单元测试。

用法：
  python3 scripts/gates.py --phase P0            # 全量单元（不含 e2e）
  python3 scripts/gates.py --phase P1 --quick    # 只跑架构边界 + 格契约
  python3 scripts/gates.py --phase P2 --pytest-args "-x"

判定：
- 任一 failed / error → 退出码 1；
- 预期失败（xfail-strict）不计失败，但输出里必须仍有 xfailed（目标架构未落地）；
  当某条 strict xfail 转绿（xpass）时 pytest 会直接失败，强制同步移除标记。
E2E 不在本脚本内：真跑 lab 需显式 `pytest -m e2e`（重资源，先问用户）。
"""
import argparse
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

ARCH = os.path.join("webui", "tests", "test_architecture.py")
CELLS = os.path.join("webui", "tests", "cells")


def _run(args, label):
    cmd = [sys.executable, "-m", "pytest"] + args
    print("\n[gate] {}: {}".format(label, " ".join(cmd)))
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    return proc.returncode, proc.stdout + proc.stderr


def _summary(text):
    for line in reversed([ln.strip() for ln in text.splitlines() if ln.strip()]):
        if re.search(r"\d+ (passed|failed|error|xpassed)", line):
            return line
    return "(no summary)"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", default="P0",
                    help="阶段标签（P0/P0.5/P1/P2/P3/P4/P5/P6），仅用于输出")
    ap.add_argument("--quick", action="store_true",
                    help="只跑架构边界测试与格契约测试")
    ap.add_argument("--pytest-args", default="",
                    help="追加给 pytest 的参数，如 '-x -k cell'")
    args = ap.parse_args(argv)

    extra = args.pytest_args.split() if args.pytest_args.strip() else []
    targets = [ARCH, CELLS, "-q"] if args.quick else [
        os.path.join("webui", "tests"), "-q", "-m", "not e2e"]

    rc, out = _run(targets + extra, "{} {}".format(
        args.phase, "quick" if args.quick else "unit(no e2e)"))
    summary = _summary(out)
    failed = bool(re.search(r"\b(\d+) (failed|error)", summary))

    print("\n[gate] phase={} summary: {}".format(args.phase, summary))
    if failed or rc != 0:
        print("[gate] FAIL")
        return 1
    if "xfailed" not in summary:
        print("[gate] WARN: 没有预期失败——目标架构测试是否被提前删除？")
    print("[gate] PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
