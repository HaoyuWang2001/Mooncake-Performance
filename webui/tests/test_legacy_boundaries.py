"""P5.2：报表 meta 两轴严格——缺 scenario 或 engine 直接 ValueError。"""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import report as rp  # noqa: E402


@pytest.mark.parametrize("meta", [
    {}, {"mode": "kvtest"}, {"mode": "pipeline"}, {"engine": "python"},
    {"scenario": "basic"}, {"scenario": "kvtest", "engine": "kvtest"},
])
def test_meta_without_both_axes_is_rejected(meta):
    if meta.get("scenario") not in ("basic", "pipeline"):
        with pytest.raises(ValueError):
            rp._scenario_of(meta)
    if "engine" not in meta:
        with pytest.raises(ValueError):
            rp._engine_of(meta)


def test_explicit_axes_are_authoritative():
    base = {"scenario": "basic", "engine": "python"}
    assert rp._scenario_of(base) == "basic"
    assert rp._scenario_of({"scenario": "pipeline", "engine": "python"}) == \
        "pipeline"
    assert rp._engine_of(base) == "python"
    assert rp._engine_of({"scenario": "pipeline", "engine": "kvtest"}) == \
        "kvtest"
