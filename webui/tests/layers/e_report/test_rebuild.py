#!/usr/bin/env python3
"""E-493：rebuild（--rebuild-report）——本地重建入口、combined parent、
配置来源优先级、运行时键回填、CSV 回读与场景推断。"""
import json

import pytest

from moonperf.report import rebuild as rb
from moonperf.report.interface import Reporter

pytestmark = pytest.mark.layer


def test_infer_csv_scenario():
    assert rb._infer_csv_scenario(["key_pool_size"]) == "kvtest"
    assert rb._infer_csv_scenario(["notify_pipeline"]) == "pipeline"
    assert rb._infer_csv_scenario(["num_clients"]) == "basic"
    assert rb._infer_csv_scenario(["x"]) == ""


def test_read_back_csv_rows(tmp_path):
    (tmp_path / "w1.csv").write_text(
        "num_clients,qps\n1,3.0\n", encoding="utf-8")
    rows, scenario = rb._read_back_csv_rows(str(tmp_path), "w1")
    assert rows == [{"num_clients": "1", "qps": "3.0"}]
    assert scenario == "basic"


def test_snapshot_cfg_roots_parent_and_child(tmp_path):
    child = tmp_path / "parent" / "rank"
    child.mkdir(parents=True)
    roots = rb._snapshot_cfg_roots(str(child))
    assert roots == [
        str(child / "snapshot" / "files"),
        str(tmp_path / "parent" / "snapshot" / "files"),
    ]


def test_rebuild_load_cfg_prefers_report_cfg(tmp_path):
    log_dir = tmp_path / "logs" / "w1"
    (log_dir / "report").mkdir(parents=True)
    cfg = {"scenario": "basic", "engine": "python", "deploy": "ssh"}
    (log_dir / "report" / "cfg.json").write_text(
        json.dumps(cfg), encoding="utf-8")
    loaded, source = rb._rebuild_load_cfg(str(tmp_path), str(log_dir), "w1")
    assert source == "report/cfg.json"
    assert loaded == cfg


def test_rebuild_load_cfg_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(rb, "collect_config_files", lambda root: [])
    loaded, source = rb._rebuild_load_cfg(
        str(tmp_path), str(tmp_path / "logs"), "no-such-cfg")
    assert (loaded, source) == (None, "")


def test_backfill_runtime_keys(tmp_path):
    unit = tmp_path / "report" / "1MB"
    unit.mkdir(parents=True)
    (unit / "reduced.json").write_text(json.dumps({
        "instances": [{"role": "writer"}, {"role": "writer"},
                      {"role": "reader"}],
        "meta": {"warmup_s": 5.0},
    }), encoding="utf-8")
    cfg = {}
    rb._backfill_runtime_keys(cfg, str(tmp_path))
    assert cfg == {"_writer_count": 2, "_reader_count": 1,
                   "_kvtest_warmup_duration": 5.0}


def test_backfill_runtime_keys_never_overwrites(tmp_path):
    unit = tmp_path / "report" / "1MB"
    unit.mkdir(parents=True)
    (unit / "reduced.json").write_text(json.dumps({
        "instances": [{"role": "writer"}],
    }), encoding="utf-8")
    cfg = {"_writer_count": 9}
    rb._backfill_runtime_keys(cfg, str(tmp_path))
    assert cfg["_writer_count"] == 9


def test_rebuild_reports_missing_logs_returns_2(tmp_path, monkeypatch):
    monkeypatch.setattr(rb, "RESULTS_DIR", str(tmp_path))
    assert rb.rebuild_reports("no-run") == 2


def test_rebuild_reports_delegates_single(tmp_path, monkeypatch):
    monkeypatch.setattr(rb, "RESULTS_DIR", str(tmp_path))
    (tmp_path / "run" / "logs").mkdir(parents=True)
    calls = []
    monkeypatch.setattr(rb, "_rebuild_single_run",
                        lambda d, a=None: calls.append(d) or (0, True))
    assert rb.rebuild_reports("run") == 0
    assert calls == [str(tmp_path / "run")]


def test_combined_parent_recurses(tmp_path, monkeypatch):
    monkeypatch.setattr(rb, "RESULTS_DIR", str(tmp_path))
    child = tmp_path / "p" / "rank"
    (child / "logs").mkdir(parents=True)
    monkeypatch.setattr(rb, "_combined_run_children",
                        lambda d: [str(child)])
    seen = []
    monkeypatch.setattr(rb, "_rebuild_single_run",
                        lambda d, a=None: seen.append(d) or (0, True))
    monkeypatch.setattr(rb, "_render_combined_overview", lambda d: None)
    assert rb.rebuild_reports("p") == 0
    assert seen == [str(child)]


def test_reporter_rebuild_delegates(monkeypatch):
    calls = []

    def fake(ts, flags=None):
        calls.append((ts, flags))
        return 0

    from moonperf.report import rebuild as rb_module
    monkeypatch.setattr(rb_module, "rebuild_reports", fake)
    assert Reporter().rebuild("TS", {"flags": {"verbose": True}}) == 0
    assert calls[0][0] == "TS"
    assert calls[0][1].verbose is True
