#!/usr/bin/env python3
"""L0 / E-477：六层 surface 冒烟——可导入、关键符号可调用。

脚手架自检：surface 是层测试唯一入口，入口坏了所有层套件都不可信。
"""
import pytest

from layers.a_config import surface as a_config
from layers.b_orchestration import surface as b_orchestration
from layers.c_run import surface as c_run
from layers.d_collect import surface as d_collect
from layers.e_report import surface as e_report
from layers.f_webui import surface as f_webui

pytestmark = pytest.mark.layer


def test_a_config_surface_importable():
    assert callable(a_config.load_run_specs)
    assert issubclass(a_config.ConfigError, RuntimeError)


def test_b_orchestration_surface_importable():
    for fn in (b_orchestration._scenario_runner,
               b_orchestration.run_basic_scenario,
               b_orchestration.run_pipeline_scenario,
               b_orchestration.run_kvtest_scenario):
        assert callable(fn)


def test_c_run_surface_importable():
    assert callable(c_run.deployment_for)
    assert isinstance(c_run.Deployment, type)
    assert issubclass(c_run.DeploymentError, RuntimeError)
    for fn in (c_run.adapt_plan, c_run.single_role_plan,
               c_run.build_instance_config, c_run.artifact_base,
               c_run.artifact_prefix, c_run.writer_operation,
               c_run.reader_operation):
        assert callable(fn)
    # C 重塑面（Runner 模板 + 三轴基类）
    for cls in (c_run.Runner, c_run.Scenario, c_run.Engine, c_run.Deploy):
        assert isinstance(cls, type)
    assert callable(c_run.runner_for)
    assert issubclass(c_run.ScenarioFailed, RuntimeError)


def test_d_collect_surface_importable():
    for fn in (d_collect.compute_stats, d_collect.python_map_instance,
               d_collect.kvtest_map_instance, d_collect.have_sketch,
               d_collect.partial_reduce_run, d_collect.finalize_partial,
               d_collect.kvtest_finalize_stage):
        assert callable(fn)


def test_e_report_surface_importable():
    assert callable(e_report.render_scenario)
    assert callable(e_report.write_scenario_csv)
    assert isinstance(e_report.TEMPLATES, dict)
    assert set(e_report.TEMPLATES) == {"basic", "pipeline"}
    assert isinstance(e_report.BASIC_CSV_HEADER, list)
    assert isinstance(e_report.KVTEST_CSV_HEADER, list)


def test_f_webui_surface_importable():
    assert callable(f_webui.create_server)
