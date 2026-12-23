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


def test_write_scenario_csv_unknown_primary_node_does_not_raise(
        tmp_path, capsys):
    """E1 回归：primary 节点名不在 cluster nodes 中时降级填名字，不炸报表。"""
    cfg = {"scenario": "basic", "operation": "put", "protocol": "tcp",
           "work_mode": "put", "data_size": ["1MB"], "duration": 1,
           "warmup": {"duration": 0},
           "params": [{"num_clients": 1, "num_threads": 1}],
           "batch_size": 1, "key_count": 100, "target_qps": 0,
           "client_node": "node3", "_primary_node": "node3"}
    cluster = {"nodes": {"n1": {"ip": "10.0.0.1"}}}
    rows = _impl.write_scenario_csv(
        str(tmp_path), cfg, "T", "/cfg/w1.json", cluster, [],
        result_dir=str(tmp_path))
    assert rows == []
    out = capsys.readouterr().out
    assert "unknown node node3" in out


def test_write_scenario_csv_pipeline_requires_reduced(tmp_path):
    cfg = {"engine": "python", "scenario": "pipeline",
           "data_size": ["1MB"], "duration": 1,
           "writer": {"count_per_node": 1}, "reader": {"count_per_node": 1}}
    with pytest.raises(RuntimeError, match="reduced.json"):
        _impl.write_scenario_csv(
            str(tmp_path), cfg, "20260101-0000", "/cfg/w1.json", {}, [])


def _write_reduced(tmp_path, meta, sizes, instances):
    unit = tmp_path / "report" / "8KB"
    unit.mkdir(parents=True, exist_ok=True)
    (unit / "reduced.json").write_text(json.dumps({
        "meta": meta, "sizes": sizes, "instances": instances}),
        encoding="utf-8")


_PCTS = {k: 1.0 for k in ("p50_ms", "p90_ms", "p95_ms", "p99_ms",
                          "p999_ms", "p9999_ms")}


def test_write_scenario_csv_kvtest_basic_client_row(tmp_path):
    """kvtest basic：client 行 → BASIC 表头（key_count 来自配置；
    单元目录 c{c}_t{t}_{ds}，num_threads 取 combo t）。"""
    inst = {"iid": 0, "role": "client", "op": "get_buffer",
            "node": "10.0.0.1", "total": 600, "success": 600,
            "failure": 0, "wall_s": 30.0, "bytes": 600 * 8192,
            "avg_ms": 1.4, "min_ms": 0.8, "max_ms": 4.4,
            "pcts": dict(_PCTS), "thresholds": {}, "notify": {}, "queue": {}}
    unit = tmp_path / "report" / "c1_t4_8KB"
    unit.mkdir(parents=True, exist_ok=True)
    (unit / "reduced.json").write_text(json.dumps({
        "meta": {"config": "w1", "scenario": "basic",
                 "engine": "kvtest", "deploy": "k8s"},
        "sizes": {"8KB": {"summary": {"bytes": 600 * 8192,
                                      "wall_s": 30.0,
                                      "throughput_mb_s": 0.16}}},
        "instances": [inst]}), encoding="utf-8")
    cfg = {"scenario": "basic", "engine": "kvtest",
           "operation": "get", "protocol": "tcp",
           "data_size": ["8KB"], "duration": 30, "warmup": {"duration": 3},
           "key_count": 1000, "target_qps": 20,
           "params": [{"num_clients": 1, "num_threads": 4}],
           "client_node": "n1",
           "kvtest": {"port_base": 9201, "local_port_base": 12345}}
    rows = _impl.write_scenario_csv(str(tmp_path), cfg, "T", "/cfg/w1.json",
                                    None, [], result_dir=str(tmp_path))
    assert len(rows) == 1
    assert rows[0]["key_count"] == 1000
    assert rows[0]["operation"] == "get"
    assert rows[0]["num_threads"] == 4
    assert rows[0]["total"] == 600 and rows[0]["total_bytes"] == 600 * 8192
    head = open(str(tmp_path / "w1.csv"), encoding="utf-8").readline()
    assert head.strip().split(",") == _impl.BASIC_CSV_HEADER


def test_write_scenario_csv_kvtest_pipeline_rows_stay_kvtest(tmp_path):
    """pipeline 行不得携带 key_count（KVTEST 表头回归，e2e 事故）。"""
    def inst(iid, role, op):
        return {"iid": iid, "role": role, "op": op, "node": "10.0.0.1",
                "total": 10, "success": 10, "failure": 0, "wall_s": 10.0,
                "bytes": 10 * 8192, "avg_ms": 1.0, "min_ms": 0.5,
                "max_ms": 2.0, "pcts": dict(_PCTS), "thresholds": {},
                "notify": {}, "queue": {}}
    _write_reduced(tmp_path, {"config": "w1", "scenario": "pipeline",
                              "engine": "kvtest", "deploy": "k8s"},
                   {"8KB": {"role_summaries": {"writer": dict(_PCTS),
                                               "reader": dict(_PCTS)}}},
                   [inst(0, "writer", "upsert"),
                    inst(1, "reader", "get_buffer")])
    cfg = {"scenario": "pipeline", "engine": "kvtest",
           "writer_and_reader_in_one_pod": True, "protocol": "tcp",
           "data_size": ["8KB"], "duration": 10, "base_qps": 20,
           "writer": {"count_per_node": 1, "port_base": 9101,
                      "operation": "put"},
           "reader": {"count_per_node": 1, "port_base": 9201,
                      "num_threads": 1, "operation": "get_buffer"},
           "kvtest": {"key_pool_size": 128}}
    rows = _impl.write_scenario_csv(str(tmp_path), cfg, "T", "/cfg/w1.json",
                                    None, [], result_dir=str(tmp_path))
    assert {r["role"] for r in rows} == {"writer", "reader"}
    for r in rows:
        assert "key_count" not in r
    head = open(str(tmp_path / "w1.csv"), encoding="utf-8").readline()
    assert head.strip().split(",") == _impl.KVTEST_CSV_HEADER


def test_write_run_report_logs_overview_path(monkeypatch, tmp_path):
    logs = []
    monkeypatch.setattr("moonperf.report.interface.log",
                        lambda msg: logs.append(msg))
    monkeypatch.setattr(_impl, "_write_detail_csv", lambda *a: "csv")
    ov = tmp_path / "report" / "overview.html"
    monkeypatch.setattr(_impl, "_render_run_overview", lambda *a, **k: str(ov))
    Reporter().write_run_report(_ctx(ts_dir=str(tmp_path)), [])
    assert len(logs) == 1
    assert logs[0].startswith("[report] overview -> ")
    assert logs[0].endswith("overview.html")


# ---- E-518：运行期真实值喂入 live 报表路径 --------------------------------

def test_generate_reports_nodes_fallback_from_cfg(monkeypatch):
    """节点数缺省取 cfg['_kvtest_nodes']（legacy report_kwargs nodes 同位）。"""
    seen = {}

    def fake_units(cfg, d, f, **kw):
        seen.update(kw)
        return ["/x/report.html"]

    monkeypatch.setattr(_impl, "_generate_report_units", fake_units)
    cfg = {"scenario": "pipeline", "engine": "python", "_kvtest_nodes": 6}
    assert _impl._generate_reports(
        cfg, "/tmp/x", _impl.Flags({}), mode="pipeline") == ["/x/report.html"]
    assert seen["nodes"] == 6
    seen.clear()
    _impl._generate_reports(cfg, "/tmp/x", _impl.Flags({}), mode="pipeline",
                            nodes=2)
    assert seen["nodes"] == 2          # 显式 nodes 优先


def test_kvtest_render_stage_fills_params_with_runtime_nodes(
        tmp_path, monkeypatch):
    """live kvtest 参数卡：reduced 无 params 时按 cfg 生成（节点数/×N 用真值）。"""
    unit = tmp_path / "report" / "8KB"
    unit.mkdir(parents=True)
    (unit / "reduced.json").write_text(json.dumps({
        "meta": {"config": "w1", "mode": "pipeline", "scenario": "pipeline",
                 "engine": "kvtest", "deploy": "k8s", "unit": "8KB",
                 "unit_size": "8KB"},
        "sizes": {}}), encoding="utf-8")

    class FakeRP:
        def __init__(self):
            self.seen = None

        def render_scenario(self, data, out_dir, echarts, rel_base=None):
            self.seen = data
            return (os.path.join(out_dir, "report.html"),
                    os.path.join(out_dir, "data.js"))

    fake = FakeRP()
    monkeypatch.setattr(_impl, "_report_module", lambda: fake)
    cfg = {"scenario": "pipeline", "engine": "kvtest", "protocol": "tcp",
           "data_size": ["8KB"], "duration": 10, "base_qps": 105,
           "qps_multiple": 1, "notify_count": 4,
           "writer": {"count_per_node": 2, "operation": "upsert_from"},
           "reader": {"count_per_node": 2, "operation": "get_buffer",
                      "num_threads": 1},
           "_kvtest_nodes": 3}
    written = _impl._kvtest_render_stage(
        cfg, str(tmp_path), _impl.Flags({}))
    assert written and written[0].endswith("report.html")
    params = dict(fake.seen["meta"]["params"])
    assert params["节点数"] == 3
    assert "105 × 3 节点" in params["目标写 QPS"]
    meta = json.loads((unit / "meta.json").read_text(encoding="utf-8"))
    assert meta["params"] == fake.seen["meta"]["params"]


def test_scenario_csv_client_count_uses_runtime_totals(tmp_path):
    """pipeline CSV client_count 取运行期真实总数（不是 'N*1' 回退串）。"""
    def inst(iid, role, op):
        return {"iid": iid, "role": role, "op": op, "node": "10.0.0.1",
                "total": 10, "success": 10, "failure": 0, "wall_s": 10.0,
                "bytes": 10 * 8192, "avg_ms": 1.0, "min_ms": 0.5,
                "max_ms": 2.0, "pcts": dict(_PCTS), "thresholds": {},
                "notify": {}, "queue": {}}

    _write_reduced(tmp_path, {"config": "w1", "scenario": "pipeline",
                              "engine": "kvtest", "deploy": "k8s"},
                   {"8KB": {"role_summaries": {"writer": dict(_PCTS),
                                               "reader": dict(_PCTS)}}},
                   [inst(0, "writer", "upsert_from"),
                    inst(1, "writer", "upsert_from"),
                    inst(2, "reader", "get_buffer"),
                    inst(3, "reader", "get_buffer")])
    cfg = {"scenario": "pipeline", "engine": "kvtest",
           "writer_and_reader_in_one_pod": True, "protocol": "tcp",
           "data_size": ["8KB"], "duration": 10, "base_qps": 105,
           "writer": {"count_per_node": 2, "port_base": 9101,
                      "operation": "upsert_from"},
           "reader": {"count_per_node": 2, "port_base": 9201,
                      "num_threads": 1, "operation": "get_buffer"},
           "kvtest": {"key_pool_size": 128},
           "_writer_count": 6, "_reader_count": 6}
    rows = _impl.write_scenario_csv(str(tmp_path), cfg, "T", "/cfg/w1.json",
                                    None, [], result_dir=str(tmp_path))
    assert rows
    assert all(r["client_count"] == 6 for r in rows)


def test_write_scenario_csv_kvtest_basic_multiple_combos(tmp_path):
    """kvtest basic 多 combo：按 c{c}_t{t}_{ds} 单元逐实例出 BASIC 行。"""
    pcts = {k: 1.0 for k in ("p50_ms", "p90_ms", "p95_ms", "p99_ms",
                             "p999_ms", "p9999_ms")}

    def inst(iid):
        return {"iid": iid, "role": "client", "op": "get", "node": "10.0.0.1",
                "total": 10, "success": 10, "failure": 0, "wall_s": 10.0,
                "bytes": 10 * 8192, "avg_ms": 1.0, "min_ms": 0.5,
                "max_ms": 2.0, "pcts": dict(pcts), "thresholds": {},
                "notify": {}, "queue": {}}

    for unit, iids in (("c1_t2_8KB", [0]), ("c2_t4_8KB", [1, 2])):
        d = tmp_path / "report" / unit
        d.mkdir(parents=True)
        (d / "reduced.json").write_text(json.dumps({
            "meta": {"config": "w1", "scenario": "basic",
                     "engine": "kvtest", "deploy": "ssh"},
            "sizes": {"8KB": {"summary": {}}},
            "instances": [inst(i) for i in iids]}), encoding="utf-8")
    cfg = {"scenario": "basic", "engine": "kvtest", "operation": "get",
           "protocol": "tcp", "data_size": ["8KB"], "duration": 10,
           "warmup": {"duration": 0}, "key_count": 1000, "target_qps": 0,
           "params": [{"num_clients": 1, "num_threads": 2},
                      {"num_clients": 2, "num_threads": 4}],
           "client_node": "n1",
           "kvtest": {"port_base": 9201, "local_port_base": 12345}}
    rows = _impl.write_scenario_csv(str(tmp_path), cfg, "T", "/cfg/w1.json",
                                    None, [], result_dir=str(tmp_path))
    assert len(rows) == 3
    assert [r["num_threads"] for r in rows] == [2, 4, 4]
    assert all(r["num_clients"] == 1 for r in rows)
    assert all(r["key_count"] == 1000 for r in rows)


def test_build_report_params_basic_kvtest_uses_unit_combo():
    cfg = {"scenario": "basic", "engine": "kvtest", "operation": "get",
           "protocol": "tcp", "duration": 10, "warmup": {"duration": 2},
           "key_count": 1000, "target_qps": 20, "client_node": "n1",
           "params": [{"num_clients": 2, "num_threads": 4}],
           "kvtest": {"port_base": 9201, "local_port_base": 12345}}
    meta = {"scenario": "basic", "engine": "kvtest", "deploy": "k8s",
            "unit_size": "8KB", "unit_clients": 2, "unit_threads": 4}
    ps = dict(_impl._build_report_params(cfg, meta, nodes=2))
    assert ps["客户端数"] == 2 and ps["线程数"] == 4
    assert ps["操作"] == "get" and ps["数据大小"] == "8KB"
