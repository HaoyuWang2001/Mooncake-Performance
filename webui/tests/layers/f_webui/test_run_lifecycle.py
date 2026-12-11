"""F 层 · 实例 → run 生命周期状态机（假子进程，真实 MGR 轮询驱动）。

E-504（L5）：plan §6① 裁定——run 用例 monkeypatch runmgr 的子进程执行，
状态机（running → done/failed、ts_dir 保留、并发守卫 409）按真实 manager
的轮询路径验证。
"""
import os

import pytest

from layers.f_webui import fixtures

pytestmark = pytest.mark.layer

SELECTOR = {"files": ["configs/python/basic/get.json"]}


def _start(api, flags, body_extra=None):
    body = {"selector": SELECTOR, "flags": flags}
    body.update(body_extra or {})
    return api.req("POST", "/api/run", body)


def test_run_lifecycle_done(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    fixtures.fake_popen(monkeypatch, lines=["Results: outputs/20260101-0000"],
                        rc=0, polls=1)   # 先 running 一次（parse_ts_dir 生效）
    with guard:
        code, d = _start(api, fixtures.channel_flags(tmp_path))
        assert code == 200, d
        rid = d["run"]["id"]
        assert d["run"]["status"] == "running"
        code, run = fixtures.wait_status(api, rid, want=("done",))
    assert code == 200 and run is not None
    assert run["status"] == "done" and run["rc"] == 0
    assert run["ts_dir"] == "outputs/20260101-0000"


def test_run_lifecycle_failed_keeps_ts_dir(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    fixtures.fake_popen(monkeypatch,
                        lines=["Results: outputs/20260101-0001",
                               "SUMMARY: 0 scenarios OK, 1 FAILED"],
                        rc=1, polls=1)
    with guard:
        code, d = _start(api, fixtures.channel_flags(tmp_path))
        assert code == 200, d
        rid = d["run"]["id"]
        code, run = fixtures.wait_status(api, rid, want=("failed",))
    assert run["status"] == "failed" and run["rc"] == 1
    assert run["ts_dir"] == "outputs/20260101-0001"   # 失败现场保留


def test_active_run_conflict_409(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    flags = fixtures.channel_flags(tmp_path)
    # 5 次 poll 内保持 running（约 5s），足够第二次 POST
    fixtures.fake_popen(monkeypatch, lines=[], rc=0, polls=5)
    with guard:
        code, d = _start(api, flags)
        assert code == 200, d
        first = d["run"]
        assert first["status"] == "running"

        code, d = _start(api, flags)
        assert code == 409, d
        assert "shared resource" in d["error"] or "active" in d["error"]

        code, run = fixtures.wait_status(api, first["id"], want=("done",))
        assert run["status"] == "done"
        # 槽位释放后同一选择可以再次发起
        fixtures.fake_popen(monkeypatch, lines=[], rc=0, polls=0)
        code, d = _start(api, flags)
        assert code == 200, d


def test_run_ids_and_stream_validation(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    with guard:
        for method, path in (("GET", "/api/runs/nope"),
                             ("POST", "/api/runs/nope/stop"),
                             ("POST", "/api/runs/nope/reattach")):
            code, d = api.req(method, path, {} if method == "POST" else None)
            assert code == 404 and "no such run" in d["error"]
