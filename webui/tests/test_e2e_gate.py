#!/usr/bin/env python3
"""E2E 门控：mc-bench 命名空间探测按显式标记判定。

事故 20261201：gate 用 `"mc-bench" not in out`，而 kubectl 的 NotFound
报错文本本身就含 `mc-bench`，于是「命名空间不存在」被误判为「未就绪」，
E2E 全部静默 skip（-m e2e 永远 0 跑）。改为远端显式输出 PRESENT/ABSENT，
只认 ABSENT；ssh/kubectl 失败（空输出）按未就绪处理。
"""
import importlib.util
import os

_HERE = os.path.dirname(os.path.abspath(__file__))


def _conftest():
    path = os.path.join(_HERE, "e2e", "conftest.py")
    spec = importlib.util.spec_from_file_location("e2e_conftest", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_e2e_ns_gate_parses_explicit_markers():
    ns_absent = _conftest()._ns_absent
    assert ns_absent("ABSENT\n")
    assert ns_absent("Warning: x\nABSENT\n")     # 取最后一行标记
    assert not ns_absent("PRESENT\n")
    assert not ns_absent("")


def test_e2e_ns_gate_ignores_kubectl_notfound_text():
    """回归：kubectl NotFound 文本含 mc-bench，不能据此放行，也不能据此拦截。"""
    ns_absent = _conftest()._ns_absent
    err = ('Error from server (NotFound): namespaces "mc-bench" '
           'not found\n')
    assert not ns_absent(err)        # 无显式标记 -> 视为未就绪（保守）
