#!/usr/bin/env python3
"""E-491：D 层收集——partial→reduced finalize（幂等/early_stop/缺轴容错）、
本地补算 stats/trace、文件名元信息推导、Collector 委托。"""
import gzip
import json
import os

import pytest

from moonperf.collection import interface as collection_interface
from moonperf.collection import local

pytestmark = pytest.mark.layer

META = {"scenario": "pipeline", "engine": "python", "deploy": "ssh",
        "ts_from": 1.0, "ts_to": 2.0}


class FakeReport:
    def __init__(self):
        self.canonical_calls = 0

    def canonical_meta(self, meta, where="artifact"):
        self.canonical_calls += 1
        for key in ("scenario", "engine", "deploy"):
            if key not in meta:
                raise ValueError("{}: missing {}".format(where, key))
        return dict(meta)

    def reduce_monitors(self, *a, **k):
        return {"mem": []}

    def reduce_monitor_sites(self, *a, **k):
        return []

    def finalize_digests(self, data, monitors, sites, partial_bytes=None):
        out = dict(data)
        out["finalized"] = True
        out["partial_bytes"] = partial_bytes
        return out


def _write_partial(path, meta):
    path.mkdir(parents=True, exist_ok=True)
    with gzip.open(path / "partial.json.gz", "wb") as f:
        f.write(json.dumps({"meta": meta, "sizes": {}}).encode("utf-8"))


@pytest.fixture
def fake_report(monkeypatch):
    rep = FakeReport()
    modules = {"report": rep}
    monkeypatch.setattr(local, "_script",
                        lambda name, filename: modules[name])
    return rep


def test_finalize_stage_writes_reduced(tmp_path, fake_report):
    _write_partial(tmp_path / "report" / "u1", META)
    written = local.finalize_stage(str(tmp_path))
    assert written == [str(tmp_path / "report" / "u1" / "reduced.json")]
    with open(written[0], encoding="utf-8") as f:
        data = json.load(f)
    assert data["finalized"] is True
    assert data["partial_bytes"] > 0


def test_finalize_stage_idempotent(tmp_path, fake_report):
    _write_partial(tmp_path / "report" / "u1", META)
    local.finalize_stage(str(tmp_path))
    calls = fake_report.canonical_calls
    local.finalize_stage(str(tmp_path))          # 已有 reduced：直接返回
    assert fake_report.canonical_calls == calls


def test_finalize_stage_early_stop(tmp_path, fake_report):
    _write_partial(tmp_path / "report" / "u1", META)
    written = local.finalize_stage(str(tmp_path), early_stop=True)
    with open(written[0], encoding="utf-8") as f:
        assert json.load(f)["meta"]["early_stop"] is True


def test_finalize_stage_missing_axes_keeps_meta(tmp_path, fake_report):
    _write_partial(tmp_path / "report" / "u1",
                   {"ts_from": 1.0, "ts_to": 2.0})
    written = local.finalize_stage(str(tmp_path))
    with open(written[0], encoding="utf-8") as f:
        data = json.load(f)
    assert "engine" not in data["meta"]          # 原文保留，不中断
    assert data["finalized"] is True


def test_collect_local_stats_recomputes(tmp_path, monkeypatch):
    log = tmp_path / "job_1MB.writer_n1.log"
    log.write_text("RESULT x\n", encoding="utf-8")

    class FakeLogstats:
        @staticmethod
        def compute_stats(path, **kwargs):
            return {"meta": {"source": os.path.basename(path)}}

    monkeypatch.setattr(local, "_script",
                        lambda name, filename: FakeLogstats())
    stats = local.collect_local_stats(str(tmp_path))
    assert stats == [str(log) + ".stats.json"]
    with open(stats[0], encoding="utf-8") as f:
        assert json.load(f)["meta"]["recomputed"] is True


def test_collect_local_stats_keeps_pulled(tmp_path, monkeypatch):
    log = tmp_path / "job_1MB.writer_n1.log"
    log.write_text("RESULT x\n", encoding="utf-8")
    pulled = tmp_path / "job_1MB.writer_n1.log.stats.json"
    pulled.write_text("{}", encoding="utf-8")

    class FakeLogstats:
        @staticmethod
        def compute_stats(path, **kwargs):
            raise AssertionError("must not recompute a pulled stats")

    monkeypatch.setattr(local, "_script",
                        lambda name, filename: FakeLogstats())
    assert local.collect_local_stats(str(tmp_path)) == [str(pulled)]


def test_collect_local_traces_from_glog(tmp_path, monkeypatch):
    glog = tmp_path / "job_1MB.writer_n1.glog"
    glog.write_text("trace\n", encoding="utf-8")

    class FakeTrace:
        @staticmethod
        def compute_trace_stats(path, **kwargs):
            return {"meta": {}}

    monkeypatch.setattr(local, "_script",
                        lambda name, filename: FakeTrace())
    traces = local.collect_local_traces(str(tmp_path))
    assert traces == [str(glog) + ".trace.json"]


def test_is_client_log_filters_stage_logs():
    assert local.is_client_log("put_1MB.writer_n1.log") is True
    assert local.is_client_log("put.remove-keys.log") is False
    assert local.is_client_log("put.generate-data.log") is False
    assert local.is_client_log("mem.err.log") is False
    assert local.is_client_log("x.kvtest_1MB.log") is False


def test_derive_log_meta_role_size_node(tmp_path):
    path = tmp_path / "pod-0" / "job_1MB.writer_n1_w1.log"
    path.parent.mkdir(parents=True)
    meta = local.derive_log_meta(str(path), str(tmp_path))
    assert meta["size"] == "1MB"
    assert meta["role"] == "writer"
    assert meta["node"] == "n1"
    assert meta["pod"] == "pod-0"


def test_data_warmup_cutoff_min():
    data = {"sizes": {"1MB": {"warmup_cutoff": 3.0},
                      "2MB": {"warmup_cutoff": 1.5}}}
    assert local.data_warmup_cutoff(data) == 1.5
    assert local.data_warmup_cutoff({}) is None


def test_collector_delegates(monkeypatch):
    calls = []
    monkeypatch.setattr(local, "collect_local_stats",
                        lambda d: calls.append(("stats", d)) or ["s"])
    monkeypatch.setattr(local, "collect_local_traces",
                        lambda d: calls.append(("traces", d)) or ["t"])
    monkeypatch.setattr(local, "finalize_stage",
                        lambda d, early_stop=False: calls.append(
                            ("reduce", d, early_stop)) or ["r"])
    collector = collection_interface.Collector()
    assert collector.collect(None, None, None, "/L", pull_raw=False,
                             timeout_s=1) == {"stats": ["s"], "traces": ["t"]}
    assert collector.reduce("/L", early_stop=True) == ["r"]
    assert calls == [("stats", "/L"), ("traces", "/L"),
                     ("reduce", "/L", True)]
