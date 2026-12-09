#!/usr/bin/env python3
"""E-492：报表层——workload 报表编排（cfg 归档/CSV/渲染）、run 级 detail
CSV + overview + PNG、中间产物清理、flags 视图。"""
import json
import os

import pytest

from moonperf.execution import RunOutcome
from moonperf.report import _impl
from moonperf.report.interface import Reporter

pytestmark = pytest.mark.layer


class FlagValue:
    """构造 Flags 视图的简单属性对象（与生产 flags dict 同形）。"""

    def __init__(self, **kw):
        self._kw = kw

    def __getattr__(self, name):
        return self._kw.get(name)


def _workload(cfg):
    return {"workload": {"name": "w1", "path": "configs/x/w1.json", "cfg": cfg}}


def _ctx(**over):
    ctx = {"ts": "20260101-0000", "ts_dir": "/tmp/res", "deploy": "ssh",
           "dry_run": False, "flags": {}}
    ctx.update(over)
    return ctx


def test_flags_view():
    flags = _impl.Flags({"deploy": "ssh", "png": True})
    assert flags.deploy == "ssh"
    assert flags.png is True
    assert flags.missing is None


def test_reporter_resets_render_acc():
    _impl._REPORT_ACC.append({"data": {}})
    Reporter()
    assert _impl._REPORT_ACC == []


def test_write_workload_report_kvtest_order(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(_impl, "_persist_effective_cfg",
                        lambda cfg, log_dir: calls.append("persist"))
    monkeypatch.setattr(_impl, "_kvtest_generate_reports",
                        lambda cfg, d, f, early_stop=False:
                        calls.append(("render", early_stop)))
    monkeypatch.setattr(_impl, "write_scenario_csv",
                        lambda *a, **k: calls.append("csv") or [{"cfg": "w1"}])
    cfg = {"engine": "kvtest", "scenario": "pipeline"}
    rows = Reporter().write_workload_report(
        _ctx(), _workload(cfg), str(tmp_path), {}, [], early=True)
    assert calls == ["persist", ("render", True), "csv"]
    assert rows == [{"cfg": "w1"}]


def test_write_workload_report_pipeline_reduces_before_csv(
        monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(_impl, "_persist_effective_cfg",
                        lambda cfg, log_dir: None)
    monkeypatch.setattr(_impl, "_generate_reports",
                        lambda cfg, d, f, early_stop=False, mode="pipeline":
                        calls.append(("render", mode)))
    monkeypatch.setattr(_impl, "write_scenario_csv",
                        lambda *a, **k: calls.append("csv") or [])
    cfg = {"engine": "python", "scenario": "pipeline"}
    Reporter().write_workload_report(
        _ctx(), _workload(cfg), str(tmp_path), {}, [])
    assert calls == [("render", "pipeline"), "csv"]


def test_write_workload_report_basic_csv_before_render(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(_impl, "_persist_effective_cfg",
                        lambda cfg, log_dir: None)
    monkeypatch.setattr(_impl, "_generate_reports",
                        lambda cfg, d, f, early_stop=False, mode="pipeline":
                        calls.append(("render", mode)))
    monkeypatch.setattr(_impl, "write_scenario_csv",
                        lambda *a, **k: calls.append("csv") or [])
    cfg = {"engine": "python", "scenario": "basic"}
    Reporter().write_workload_report(
        _ctx(), _workload(cfg), str(tmp_path), {}, [])
    assert calls == ["csv", ("render", "basic")]


def test_persist_effective_cfg_strips_private(tmp_path):
    _impl._persist_effective_cfg({"scenario": "basic", "__cfg_path__": "x"},
                                 str(tmp_path))
    with open(tmp_path / "report" / "cfg.json", encoding="utf-8") as f:
        data = json.load(f)
    assert data == {"scenario": "basic"}


def test_write_detail_csv_header_basic(tmp_path):
    path = _impl._write_detail_csv(
        str(tmp_path), {"basic"},
        [{"scenario": "basic", "operation": "put", "qps": 1.0},
         {"scenario": "basic", "operation": "get", "qps": 2.0}])
    with open(path, encoding="utf-8") as f:
        header = f.readline().strip().split(",")
    assert header == _impl.BASIC_CSV_HEADER


def test_write_run_report_keeps_total_rows(monkeypatch, tmp_path):
    captured = {}
    monkeypatch.setattr(
        _impl, "_write_detail_csv",
        lambda ts_dir, cats, rows: captured.update(
            cats=set(cats), rows=list(rows)) or "csv")
    monkeypatch.setattr(_impl, "_render_run_overview", lambda *a, **k: None)
    out = RunOutcome(
        name="w1", workload=_workload({"scenario": "pipeline"}),
        log_dir="/tmp/res/logs/w1",
        rows=[{"scenario": "pipeline", "instance": "i0"},
              {"scenario": "pipeline", "instance": "TOTAL"}])
    Reporter().write_run_report(_ctx(), [out])
    assert captured["cats"] == {"pipeline"}
    assert captured["rows"] == [{"scenario": "pipeline", "instance": "TOTAL"}]


def test_write_run_report_png_requires_local_artifacts(
        monkeypatch, tmp_path):
    monkeypatch.setattr(_impl, "_write_detail_csv",
                        lambda *a: "csv")
    monkeypatch.setattr(_impl, "_render_run_overview", lambda *a, **k: None)
    plots = []
    monkeypatch.setattr(_impl, "_run_legacy_plots",
                        lambda d: plots.append(d))
    ctx = _ctx(ts_dir=str(tmp_path), flags={"png": True})
    Reporter().write_run_report(ctx, [])
    assert plots == []                       # 无本地日志/采样：不绘图
    (tmp_path / "logs" / "w1").mkdir(parents=True)
    (tmp_path / "logs" / "w1" / "x.log").write_text("x", encoding="utf-8")
    Reporter().write_run_report(ctx, [])
    assert plots == [os.path.join(str(tmp_path), "logs")]


def test_cleanup_intermediates_delegates(monkeypatch):
    calls = []
    monkeypatch.setattr(
        _impl, "_cleanup_run_intermediates",
        lambda ts_dir, failed, flags: calls.append(
            (ts_dir, list(failed), flags.png)))
    Reporter().cleanup_intermediates(
        _ctx(flags={"png": True}), ["w1"])
    assert calls == [("/tmp/res", ["w1"], True)]


def test_rebuild_delegates_to_engine(monkeypatch):
    calls = []
    monkeypatch.setattr(
        _impl, "_generate_reports",
        lambda cfg, d, f, early_stop=False, mode="pipeline": calls.append(mode))
    # rebuild 的委托目标：rebuild 模块是唯一实现
    from moonperf.report import rebuild as rb
    monkeypatch.setattr(rb, "rebuild_reports",
                        lambda ts, flags=None: calls.append(ts) or 0)
    assert Reporter().rebuild("TS", {"flags": {}}) == 0
    assert calls == ["TS"]


def test_generate_reports_real_path_without_stats(tmp_path):
    """E1 回归：真实 _generate_report_units 路径（D 别名 + 脚本加载）不炸。"""
    cfg = {"scenario": "basic", "engine": "python",
           "__cfg_path__": "w1.json"}
    assert _impl._generate_reports(
        cfg, str(tmp_path), _impl.Flags({}), mode="basic") is None


def test_write_scenario_csv_pipeline_requires_reduced(tmp_path):
    cfg = {"engine": "python", "scenario": "pipeline",
           "data_size": ["1MB"], "duration": 1,
           "writer": {"count_per_node": 1}, "reader": {"count_per_node": 1}}
    with pytest.raises(RuntimeError, match="reduced.json"):
        _impl.write_scenario_csv(
            str(tmp_path), cfg, "20260101-0000", "/cfg/w1.json", {}, [])
