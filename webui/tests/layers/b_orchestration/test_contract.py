#!/usr/bin/env python3
"""E-483：B 层契约——RunOutcome / ScenarioFailed 的命名形状。"""
import pytest

from layers.b_orchestration import fixtures, surface

pytestmark = pytest.mark.layer


def test_runoutcome_defaults():
    w = fixtures.make_workload("w1")
    out = surface.RunOutcome(name="w1", workload=w, log_dir="/tmp/x")
    assert out.name == "w1"
    assert out.log_dir == "/tmp/x"
    assert out.sweep_target is None
    assert out.report_kwargs == {}
    assert out.has_artifacts is True
    assert out.rows is None


def test_scenario_failed_carries_context():
    w = fixtures.make_workload("w1")
    cause = ValueError("boom")
    exc = surface.ScenarioFailed(w, "run-window", cause, log_dir="/tmp/x")
    assert exc.name == "w1"
    assert exc.stage == "run-window"
    assert exc.cause is cause
    assert exc.log_dir == "/tmp/x"
    assert exc.workload is w
    assert exc.plan is None
    assert "w1" in str(exc) and "run-window" in str(exc)


def test_scenario_failed_is_runtime_error():
    w = fixtures.make_workload("w1")
    assert issubclass(surface.ScenarioFailed, RuntimeError)
    assert not issubclass(fixtures.StopRequested, surface.ScenarioFailed)
