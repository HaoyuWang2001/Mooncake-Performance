#!/usr/bin/env python3
"""E-496：C 收尾段远端 map/pull 传输——紧凑产物就地生成、拉回、失败只 WARN。"""
import pytest

from layers.c_run import fixtures
from moonperf.execution import map as map_mod

pytestmark = pytest.mark.layer

PLAN = {"name": "put", "remote_dir": "/r/scripts",
        "remote_log_dir": "/r/logs", "workers": ["n1"]}
ENTRY = {"worker": "n1", "log": "/r/logs/put.benchmark_c1_t2_1MB.log",
         "role": "writer", "size": "1MB"}


def test_map_runs_logstats_and_pulls_products():
    rec = fixtures.RecordingCDeploy()
    ctx = fixtures.make_ctx(ts_dir="/res")
    out = map_mod.map_and_pull(ctx, PLAN, rec, [ENTRY])
    cmds = [c[2] for c in rec.calls if c[0] == "exec"]
    assert len(cmds) == 1
    assert "--python-map-instance" in cmds[0]
    assert "--out-stats /r/logs/put.benchmark_c1_t2_1MB.log.stats.json" in cmds[0]
    assert "--out-csvstats /r/logs/put.benchmark_c1_t2_1MB.log.csvstats.json" in cmds[0]
    assert "--role writer" in cmds[0] and "--op pipeline_write" in cmds[0]
    assert out == ["/r/logs/put.benchmark_c1_t2_1MB.log.stats.json",
                   "/r/logs/put.benchmark_c1_t2_1MB.log.csvstats.json"]
    pulls = [c[1] for c in rec.calls if c[0] == "pull_files"]
    assert pulls == ["/r/logs/*.stats.json", "/r/logs/*.csvstats.json",
                     "/r/logs/*.trace.json"]


def test_map_dry_run_skips_exec():
    rec = fixtures.RecordingCDeploy()
    ctx = fixtures.make_ctx(dry_run=True)
    assert map_mod.map_and_pull(ctx, PLAN, rec, [ENTRY]) == []
    assert [c for c in rec.calls if c[0] == "exec"] == []


def test_map_failure_is_warn_only(monkeypatch):
    rec = fixtures.RecordingCDeploy()

    def boom(*a, **k):
        raise RuntimeError("remote down")

    monkeypatch.setattr(rec, "exec", boom)
    ctx = fixtures.make_ctx()
    assert map_mod.map_and_pull(ctx, PLAN, rec, [ENTRY]) == []
    # 失败仍要尝试拉回（可能已存在旧产物）
    assert [c for c in rec.calls if c[0] == "pull_files"]


def test_map_no_entries_is_noop():
    rec = fixtures.RecordingCDeploy()
    assert map_mod.map_and_pull(fixtures.make_ctx(), PLAN, rec, []) == []
    assert rec.calls == []
