"""F 层 · 产物读取面：runs 历史/日志、outputs 树、file/csv 投影。

E-504（L5）：F 只读 E 层产物（预置的 E 夹具树），不重新计算统计——
这是「报表层产出 → WebUI 展示」的单向消费契约。
"""
import os

import pytest

from layers.f_webui import fixtures

pytestmark = pytest.mark.layer


def test_runs_history_and_get(monkeypatch, tmp_path):
    made_box = {}
    api, dirs, guard = fixtures.start_server(
        monkeypatch, tmp_path,
        prepare=lambda d: made_box.update(fixtures.make_run_artifacts(d)))
    made = made_box
    with guard:
        code, d = api.req("GET", "/api/runs")
        assert code == 200
        ids = [r["id"] for r in d["runs"]]
        assert made["rid"] in ids

        code, run = api.req("GET", "/api/runs/" + made["rid"])
        assert code == 200
        assert run["status"] == "done" and run["rc"] == 0
        assert run["ts_dir"] == "outputs/" + fixtures.TS


def test_run_log_streams(monkeypatch, tmp_path):
    made_box = {}
    api, dirs, guard = fixtures.start_server(
        monkeypatch, tmp_path,
        prepare=lambda d: made_box.update(fixtures.make_run_artifacts(d)))
    made = made_box
    rid = made["rid"]
    with guard:
        code, d = api.req("GET", "/api/runs/{}/log?stream=all".format(rid))
        assert code == 200
        assert "[rank]" in d["content"] and "SUMMARY" in d["content"]

        code, d = api.req("GET", "/api/runs/{}/log?stream=rank".format(rid))
        assert code == 200
        assert d["content"].strip() == "rank half started"

        code, d = api.req("GET", "/api/runs/{}/log?stream=recall".format(rid))
        assert code == 200
        assert d["content"].strip() == "recall half started"

        code, d = api.req("GET", "/api/runs/{}/log?stream=bogus".format(rid))
        assert code == 400 and "stream" in d["error"]


def test_outputs_tree_and_file_projection(monkeypatch, tmp_path):
    made_box = {}
    api, dirs, guard = fixtures.start_server(
        monkeypatch, tmp_path,
        prepare=lambda d: made_box.update(fixtures.make_run_artifacts(d)))
    made = made_box
    ts = made["ts"]
    with guard:
        code, d = api.req("GET", "/api/outputs")
        assert code == 200
        assert ts in [o["ts"] for o in d["outputs"]]

        code, d = api.req("GET", "/api/outputs/{}/tree".format(ts))
        assert code == 200
        names = [os.path.basename(f) for f in d["files"]]
        assert "benchmark_detail.csv" in names
        assert fixtures.CFG + ".csv" in names

        rel = "outputs/{}/{}".format(ts, fixtures.CFG + ".csv")
        code, d = api.req("GET", "/api/file?path=" + rel)
        assert code == 200
        assert d["content"].splitlines()[0] == "scenario,stage,operation"

        code, d = api.req("GET", "/api/csv?path=outputs/{}/benchmark_detail.csv"
                          .format(ts))
        assert code == 200
        assert d["headers"][:2] == ["config_name", "scenario"]
        assert d["rows"] and d["rows"][0][0] == fixtures.CFG


def test_report_artifact_served_from_tree(monkeypatch, tmp_path):
    """report.html / reduced.json / data.js 都在产物树里且可读（E→F 直通）。"""
    made_box = {}
    api, dirs, guard = fixtures.start_server(
        monkeypatch, tmp_path,
        prepare=lambda d: made_box.update(fixtures.make_run_artifacts(d)))
    made = made_box
    rel_dir = "outputs/{}/logs/{}/report/8KB".format(made["ts"], made["cfg"])
    with guard:
        for name in ("report.html", "reduced.json", "data.js", "meta.json"):
            code, d = api.req("GET", "/api/file?path=" + rel_dir + "/" + name)
            assert code == 200, (name, d)
            assert d["content"]
