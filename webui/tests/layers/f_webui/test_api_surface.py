"""F 层 · 状态码精确表 + system/schedule 面 + 前端启动冒烟。

E-504（L5）：F 层接口契约——所有错误路径都必须给出显式 HTTP 状态与
reason（不静默、不 500 兜底）。
"""
import json
import os
import shutil
import subprocess

import pytest

from layers.f_webui import fixtures

pytestmark = pytest.mark.layer

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))


def test_status_contract(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    with guard:
        code, d = api.req("GET", "/api/status")
    assert code == 200
    assert d["version"] == "1.0"
    assert d["platform"] in ("posix", "windows")
    assert {"outputs": "outputs", "runs": "webui/data/runs"} == d["paths"]
    assert d["active_run"] is None


def test_help_contract(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    with guard:
        code, d = api.req("GET", "/api/help")
    assert code == 200
    md = d["markdown"]
    assert "POST /api/run" in md and "GET /api/runs" in md


# (method, path, body, expected code, 错误消息关键词)
ERROR_TABLE = [
    ("POST", "/api/run", {"selector": {"type": "file", "path": "x"}},
     400, "legacy"),
    ("POST", "/api/run", {"selector": {}}, 400, "at least one"),
    ("POST", "/api/run", {"selector": {"dirs": ["no/such/dir"]}},
     400, "not found"),
    ("POST", "/api/run",
     {"selector": {"files": ["configs/python/basic/get.json"]},
      "flags": {"mode": "k8s"}}, 400, "flags.mode"),
    ("POST", "/api/run",
     {"selector": {"files": ["configs/python/basic/get.json"]},
      "flags": {"deploy": "bogus"}}, 400, "flags.deploy"),
    ("POST", "/api/run",
     {"selector": {"files": ["configs/python/basic/get.json"]},
      "flags": {"png": True}}, 400, "png"),
    ("POST", "/api/run",
     {"selector": {"files": ["configs/python/basic/get.json"]},
      "flags": {"protocol": "bogus"}}, 400, "protocol"),
    ("GET", "/api/runs/nosuchrun", None, 404, "no such run"),
    ("GET", "/api/runs/nosuchrun/log", None, 404, "no such run"),
    ("GET", "/api/outputs/nosuchts/tree", None, 404, "no such output"),
    ("GET", "/api/file?path=benchmark.py", None, 403, "outside"),
    ("GET", "/api/config?path=benchmark.py", None, 404, "not found"),
    ("GET", "/api/config/chain?path=../etc/passwd", None, 404, "not found"),
    ("POST", "/api/outputs/delete", {"names": []}, 400, "array"),
    ("POST", "/api/schedule/start", {"plan": "x.txt"}, 400, "under schedule"),
    ("POST", "/api/schedule/start", {"plan": "../x.json"}, 404, "no such plan"),
    ("GET", "/api/schedule/plan/nosuch.json", None, 404, "no such plan"),
    ("DELETE", "/api/instances/nosuchid", None, 404, "no such instance"),
]


@pytest.mark.parametrize("method,path,body,code,keyword", ERROR_TABLE)
def test_error_status_table(monkeypatch, tmp_path, method, path, body,
                            code, keyword):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    with guard:
        got_code, payload = api.req(method, path, body)
    assert got_code == code, payload
    assert keyword in payload.get("error", ""), payload


def test_schedule_plans_isolated(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    sched = dirs["schedule"]
    src = os.path.join(ROOT, "schedule", "plan.example.json")
    shutil.copy(src, os.path.join(sched, "plan.example.json"))
    with open(os.path.join(sched, "plan.copy.json"), "w", encoding="utf-8") as f:
        with open(src, encoding="utf-8") as s:
            f.write(s.read())
    with guard:
        code, d = api.req("GET", "/api/schedule/plans")
        assert code == 200
        names = {p["name"]: p for p in d["plans"]}
        assert set(names) == {"plan.example.json", "plan.copy.json"}
        assert names["plan.example.json"]["example"] is True
        assert names["plan.copy.json"]["valid"] is True
        assert names["plan.copy.json"]["tasks"] == 2

        code, d = api.req("GET", "/api/schedule/plan/plan.copy.json")
        assert code == 200 and "tasks" in d["content"]

        # 示例计划只读；非法内容 422
        code, d = api.req("PUT", "/api/schedule/plan/plan.example.json",
                          {"content": "{}"})
        assert code == 400 and "read-only" in d["error"]
        code, d = api.req("PUT", "/api/schedule/plan/plan.bad.json",
                          {"content": "not json"})
        assert code == 422
        # 合法内容落盘
        with open(src, encoding="utf-8") as s:
            good = s.read()
        code, d = api.req("PUT", "/api/schedule/plan/plan.new.json",
                          {"content": good})
        assert code == 200 and os.path.isfile(
            os.path.join(sched, "plan.new.json"))


def test_frontend_boot_check():
    node = shutil.which("node")
    if not node:
        pytest.skip("node 不可用：前端启动冒烟需要 node（显式 skip，不静默通过）")
    script = os.path.join(ROOT, "webui", "tests", "frontend_boot_check.js")
    proc = subprocess.run([node, script], cwd=ROOT, capture_output=True,
                          text=True, timeout=60)
    assert proc.returncode == 0, proc.stdout + proc.stderr
