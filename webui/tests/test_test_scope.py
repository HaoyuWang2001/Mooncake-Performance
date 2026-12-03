"""关切格推导（Q10）：改动路径 → 格选择，只多选不漏选。"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import test_scope  # noqa: E402


def test_engine_module_selects_four_cells():
    all_cells, terms = test_scope._cell_terms(
        ["moonperf/engines/kvtest/adapter.py"])
    assert all_cells is False
    assert terms == ["kvtest"]


def test_scenario_and_deploy_modules_select_dimension_terms():
    assert test_scope._cell_terms(
        ["moonperf/scenarios/basic/plan.py"]) == (False, ["basic"])
    assert test_scope._cell_terms(
        ["moonperf/deployments/ssh/transport.py"]) == (False, ["ssh"])


def test_core_and_legacy_paths_select_all_cells():
    assert test_scope._cell_terms(
        ["moonperf/core/pipeline.py"]) == (True, [])
    assert test_scope._cell_terms(
        ["moonperf/artifacts/schema.py"]) == (True, [])
    assert test_scope._cell_terms(["benchmark.py"]) == (True, [])
