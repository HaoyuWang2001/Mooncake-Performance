#!/usr/bin/env python3
"""L0 / E-475：surface 映射锁定——层接口今天的物理位置。

物理重构（A–F 拆包）时，本文件的 diff 就是迁移清单：把断言的目标文件
换成新层模块；其余层测试断言一律不动。
"""
import inspect
import os

import pytest

from layers.a_config import surface as a_config
from layers.b_orchestration import surface as b_orchestration
from layers.c_run import surface as c_run
from layers.d_collect import surface as d_collect
from layers.e_report import surface as e_report
from layers.f_webui import surface as f_webui

pytestmark = pytest.mark.layer

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__)))))


def _relpath(obj):
    mod = inspect.getmodule(obj)
    assert mod is not None and getattr(mod, "__file__", None), repr(obj)
    return os.path.relpath(mod.__file__, ROOT).replace(os.sep, "/")


def _assert_from(obj, rel):
    got = _relpath(obj)
    assert got == rel, "{} 应来自 {}，实际 {}".format(
        getattr(obj, "__name__", obj), rel, got)


def test_a_config_surface_map():
    _assert_from(a_config.load_run_specs, "moonperf/config/_spec.py")
    _assert_from(a_config.ConfigError, "moonperf/config/_identity.py")


def test_b_orchestration_surface_map():
    for fn in (b_orchestration._scenario_runner,
               b_orchestration.run_basic_scenario,
               b_orchestration.run_pipeline_scenario,
               b_orchestration.run_kvtest_scenario):
        _assert_from(fn, "benchmark.py")


def test_b_orchestration_surface_map_new_face():
    """新主链的物理位置（迁移清单）：新编排面 + C 导出的命名契约。"""
    _assert_from(b_orchestration.run, "moonperf/orchestration/mainloop.py")
    _assert_from(b_orchestration.ScenarioFailed, "moonperf/execution/outcome.py")
    _assert_from(b_orchestration.RunOutcome, "moonperf/execution/outcome.py")
    _assert_from(b_orchestration.runner_for, "moonperf/execution/cells.py")


def test_c_run_surface_map():
    for obj in (c_run.deployment_for, c_run.Deployment, c_run.DeploymentError):
        _assert_from(obj, "moonperf/deployments/base.py")
    for fn in (c_run.adapt_plan, c_run.single_role_plan):
        _assert_from(fn, "moonperf/engines/kvtest/plan.py")
    for fn in (c_run.build_instance_config, c_run.artifact_base,
               c_run.artifact_prefix, c_run.writer_operation,
               c_run.reader_operation):
        _assert_from(fn, "moonperf/engines/kvtest/config.py")


def test_c_run_surface_map_new_face():
    """C 重塑面的物理位置（迁移清单）。"""
    _assert_from(c_run.Runner, "moonperf/execution/runner.py")
    _assert_from(c_run.Scenario, "moonperf/execution/scenario.py")
    _assert_from(c_run.Engine, "moonperf/execution/engine.py")
    _assert_from(c_run.Deploy, "moonperf/execution/deploy.py")
    _assert_from(c_run.runner_for, "moonperf/execution/cells.py")
    _assert_from(c_run.ScenarioFailed, "moonperf/execution/outcome.py")


def test_d_collect_surface_map():
    for fn in (d_collect.compute_stats, d_collect.python_map_instance,
               d_collect.kvtest_map_instance, d_collect.have_sketch):
        _assert_from(fn, "scripts/logstats.py")
    _assert_from(d_collect.partial_reduce_run,
                 "scripts/kvtest_partial_reduce.py")
    for fn in (d_collect.finalize_partial, d_collect.kvtest_finalize_stage):
        _assert_from(fn, "benchmark.py")


def test_e_report_surface_map():
    for fn in (e_report.render_scenario, e_report.normalize_meta,
               e_report.canonical_meta):
        _assert_from(fn, "scripts/report.py")
    _assert_from(e_report.write_scenario_csv, "benchmark.py")
    # 常量无法 inspect.getmodule（dict/list 无 __module__）：按来源身份锁定
    import benchmark as _bm
    import report as _rp
    assert e_report.TEMPLATES is _rp.TEMPLATES
    assert e_report.BASIC_CSV_HEADER is _bm.BASIC_CSV_HEADER
    assert e_report.PIPELINE_CSV_HEADER is _bm.PIPELINE_CSV_HEADER
    assert e_report.KVTEST_CSV_HEADER is _bm.KVTEST_CSV_HEADER


def test_f_webui_surface_map():
    _assert_from(f_webui.create_server, "webui/backend/main.py")
