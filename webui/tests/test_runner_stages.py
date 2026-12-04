"""P3：runner 阶段契约——失败路径必须能命名当前阶段。

三个 runner 的阶段标签统一经 `StageTracker.enter()`；失败处理写 detail
日志时带完整阶段历史。禁止再出现裸 `stage = "..."`（失败可能无名）。
"""
import ast
import inspect
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import benchmark as bm
from moonperf.core.stages import StageError, StageTracker

RUNNERS = ("run_basic_scenario", "run_pipeline_scenario",
           "run_kvtest_scenario")


def test_stage_tracker_records_order_and_rejects_empty():
    t = StageTracker()
    assert t.current == "init" and t.history == ("init",)
    assert t.enter("configmap/scripts") == "configmap/scripts"
    assert t.enter("deploy pods") == "deploy pods"
    assert t.history == ("init", "configmap/scripts", "deploy pods")
    for bad in ("", "   ", None, 123):
        with pytest.raises(StageError):
            t.enter(bad)
    # 非法阶段不改变当前状态
    assert t.current == "deploy pods"


def test_runner_failure_paths_carry_stage_history():
    for name in RUNNERS:
        src = inspect.getsource(getattr(bm, name))
        assert "StageTracker()" in src, name
        assert "stages.enter(" in src, name
        assert "stages.history" in src, name
        assert "_scenario_failure_report(" in src, name
        # 失败上报使用 tracker 的当前阶段，而不是局部变量
        assert "cfg_name, stage, exc" in src, name


def test_every_stage_assignment_goes_through_tracker():
    path = os.path.join(ROOT, "benchmark.py")
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    checked = 0
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef) or node.name not in RUNNERS:
            continue
        for sub in ast.walk(node):
            if not isinstance(sub, ast.Assign):
                continue
            if not any(isinstance(t, ast.Name) and t.id == "stage"
                       for t in sub.targets):
                continue
            v = sub.value
            ok = (isinstance(v, ast.Call)
                  and isinstance(v.func, ast.Attribute)
                  and v.func.attr == "enter")
            assert ok, "{}: stage 赋值必须经 stages.enter（line {}）".format(
                node.name, sub.lineno)
            checked += 1
    assert checked >= 3
