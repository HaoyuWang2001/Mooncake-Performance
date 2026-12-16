"""WebUI 用户管理（issue #43）：用户切换 / WebUI init / 一键同步推送 / 只读维护。

覆盖 E-515：
- GET /api/workspace/status 列出 hub 用户与绑定工号；
- POST /api/workspace/init|sync|push 复用 mc-config，输出捕获、错误转 400；
- GET /api/configs?user=local|<工号> 排他视图（local 仅框架、工号仅该用户）；
- 写权限从路径推导：users/<自己>/ 可写，users/<别人>/ 403，框架 configs/ 照旧；
- 实例创建带 user：部署三件套取所选用户家目录，快照仍双根冻结。
"""
import json
import os
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from moonperf.core import paths as core_paths
from webui.backend import inst_snapshot, instances
from webui.backend.common import ApiError
from webui.backend.paths import ROOT as WEB_ROOT
from webui.backend.routers import configs as cr
from webui.backend.routers import runs as rr
from webui.backend.routers import workspace as wr

WS_NAME = ".pytest-ws-43"


def _write(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f)
    return path


def _ref(path):
    return os.path.relpath(path, WEB_ROOT).replace(os.sep, "/")


def _bare(tmp_path, name="remote.git"):
    path = os.path.join(str(tmp_path), name)
    subprocess.run(["git", "init", "--bare", "-b", "main", path],
                   check=True, capture_output=True)
    return path


@pytest.fixture
def ws(monkeypatch, tmp_path):
    base = os.path.join(WEB_ROOT, WS_NAME)
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    for key in ("MC_USER", "MC_CONFIGS_INHERIT_ROOT", "MC_CONFIGS_USERS_ROOT"):
        monkeypatch.delenv(key, raising=False)
    for key in ("GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME"):
        monkeypatch.setenv(key, "ws43-test")
    for key in ("GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL"):
        monkeypatch.setenv(key, "ws43-test@example.com")
    monkeypatch.setattr(core_paths, "WORKSPACE_DIR", base)
    monkeypatch.setattr(cr, "CONF_ROOTS", [
        os.path.join(WEB_ROOT, "configs"),
        os.path.join(base, "hub", "users"),
    ])
    try:
        yield base
    finally:
        shutil.rmtree(base, ignore_errors=True)


def _bind(base, ident):
    with open(os.path.join(base, ".user"), "w", encoding="utf-8") as f:
        f.write(ident + "\n")


def _home(base, ident):
    return os.path.join(base, "hub", "users", ident)


def _seed_user(base, ident):
    home = _home(base, ident)
    for channel in ("_ssh", "_k8s"):
        for name in ("cluster", "global", "profile"):
            _write(os.path.join(home, channel, name + ".json"), {})
    _write(os.path.join(home, "python", "basic", "get.json"),
           {"engine": "python", "scenario": "basic", "duration": 5})
    return home


def _body(monkeypatch, body):
    monkeypatch.setattr(wr, "read_json_body", lambda _handler: body)
    monkeypatch.setattr(cr, "read_json_body", lambda _handler: body)


# ---------------------------------------------------------------------------
# status / init / sync / push
# ---------------------------------------------------------------------------
def test_status_without_workspace_defaults_local(ws):
    out = wr.api_workspace_status(None, {})
    assert out["bound"] is None
    assert out["users"] == []
    assert out["hub"]["is_repo"] is False


def test_status_lists_users_and_binding(ws):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    _seed_user(ws, "u2")
    out = wr.api_workspace_status(None, {})
    assert out["bound"] == "u1"
    assert out["users"] == ["u1", "u2"]


def test_webui_init_creates_user_and_switches(ws, monkeypatch, tmp_path):
    remote = _bare(tmp_path)
    _body(monkeypatch, {"user": "u1", "remote": remote})
    out = wr.api_workspace_init(None, {})
    assert out["ok"] is True and out["user"] == "u1"
    assert any("[ok] 工号 u1" in ln for ln in out["output"])
    assert open(os.path.join(ws, ".user"), encoding="utf-8").read().strip() \
        == "u1"
    assert os.path.isdir(_home(ws, "u1"))
    status = wr.api_workspace_status(None, {})
    assert status["bound"] == "u1"
    assert status["hub"]["origin"] == remote
    assert status["hub"]["is_repo"] is True


def test_webui_init_rejects_invalid_user(ws, monkeypatch):
    _body(monkeypatch, {"user": "../evil"})
    with pytest.raises(ApiError) as err:
        wr.api_workspace_init(None, {})
    assert err.value.code == 400


def test_webui_push_only_commits_own_namespace(ws, monkeypatch, tmp_path):
    remote = _bare(tmp_path)
    _body(monkeypatch, {"user": "u1", "remote": remote})
    wr.api_workspace_init(None, {})
    home = _home(ws, "u1")
    _write(os.path.join(home, "python", "basic", "new.json"), {"x": 1})
    _body(monkeypatch, {})
    out = wr.api_workspace_push(None, {})
    assert any("已推送 users/u1" in ln for ln in out["output"])
    log = subprocess.run(["git", "-C", os.path.join(ws, "hub"), "log", "-1",
                          "--format=%s"], capture_output=True, text=True,
                         encoding="utf-8").stdout.strip()
    assert log.startswith("mc-config push: update users/u1")


def test_webui_sync_pulls_remote_update(ws, monkeypatch, tmp_path):
    remote = _bare(tmp_path)
    _body(monkeypatch, {"user": "u1", "remote": remote})
    wr.api_workspace_init(None, {})
    other = os.path.join(str(tmp_path), "other")
    subprocess.run(["git", "clone", remote, other], check=True,
                   capture_output=True)
    _write(os.path.join(other, "users", "u1", "python", "basic",
                        "remote.json"), {"y": 1})
    subprocess.run(["git", "-C", other, "add", "-A"], check=True,
                   capture_output=True)
    subprocess.run(["git", "-C", other, "commit", "-m", "remote update"],
                   check=True, capture_output=True)
    subprocess.run(["git", "-C", other, "push", "origin", "main"], check=True,
                   capture_output=True)
    _body(monkeypatch, {})
    out = wr.api_workspace_sync(None, {})
    assert any("synced" in ln for ln in out["output"])
    assert os.path.isfile(os.path.join(_home(ws, "u1"), "python", "basic",
                                       "remote.json"))


# ---------------------------------------------------------------------------
# 配置清单排他视图 + 写权限
# ---------------------------------------------------------------------------
def test_config_inventory_local_only_framework(ws):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    out = cr.api_configs(None, {"user": ["local"]})
    assert out["view"] == {"user": "local", "writable": True}
    assert not any(k.startswith("users/") for k in out["categories"])
    assert "python" in out["categories"]
    assert not any("/users/" in p for p in out["general"])


def test_config_inventory_user_only_own_namespace(ws):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    _seed_user(ws, "u2")
    out = cr.api_configs(None, {"user": ["u1"]})
    assert out["view"] == {"user": "u1", "writable": True}
    assert set(out["categories"]) == {"users/u1/python"}
    assert out["general"]
    assert all("/users/u1/" in p for p in out["general"])


def test_config_inventory_other_user_is_read_only(ws):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    _seed_user(ws, "u2")
    out = cr.api_configs(None, {"user": ["u2"]})
    assert out["view"] == {"user": "u2", "writable": False}
    assert set(out["categories"]) == {"users/u2/python"}


def test_config_inventory_unknown_user_is_404(ws):
    _bind(ws, "u1")
    with pytest.raises(ApiError) as err:
        cr.api_configs(None, {"user": ["nobody"]})
    assert err.value.code == 404


def test_write_permission_matrix(ws):
    _bind(ws, "u1")
    home1 = _seed_user(ws, "u1")
    home2 = _seed_user(ws, "u2")
    assert cr._write_denied(os.path.join(home1, "_ssh", "cluster.json")) is None
    assert cr._write_denied(os.path.join(home2, "_ssh", "cluster.json"))
    assert cr._write_denied("configs/_ssh/cluster.json") is None


def test_config_put_rejects_other_user_namespace(ws, monkeypatch):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    home2 = _seed_user(ws, "u2")
    path = _ref(os.path.join(home2, "python", "basic", "get.json"))
    _body(monkeypatch, {"path": path, "content": '{"engine": "python"}'})
    with pytest.raises(ApiError) as err:
        cr.api_config_put(None, {})
    assert err.value.code == 403


def test_config_put_allows_own_namespace(ws, monkeypatch):
    _bind(ws, "u1")
    home1 = _seed_user(ws, "u1")
    path = _ref(os.path.join(home1, "python", "basic", "get.json"))
    body = {"path": path, "content": json.dumps(
        {"engine": "python", "scenario": "basic", "duration": 8,
         "data_size": ["64KB"],
         "params": [{"num_clients": 1, "num_threads": 1}]})}
    _body(monkeypatch, body)
    out = cr.api_config_put(None, {})
    assert out["ok"] is True
    assert json.load(open(os.path.join(WEB_ROOT, path),
                          encoding="utf-8"))["duration"] == 8


# ---------------------------------------------------------------------------
# 实例创建：user 决定部署三件套目录（快照仍双根冻结）
# ---------------------------------------------------------------------------
def test_resolve_flags_local_vs_user(ws):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    home2 = _seed_user(ws, "u2")
    local = inst_snapshot.resolve_effective_flags({"deploy": "ssh"}, "local")
    assert local["cluster"] == "configs/_ssh/cluster.json"
    other = inst_snapshot.resolve_effective_flags({"deploy": "ssh"}, "u2")
    assert other["cluster"] == _ref(os.path.join(home2, "_ssh",
                                                 "cluster.json"))
    with pytest.raises(inst_snapshot.SnapshotError, match="不存在"):
        inst_snapshot.resolve_effective_flags({"deploy": "ssh"}, "nobody")


def test_run_argv_uses_selected_user_defaults(ws):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    home2 = _seed_user(ws, "u2")
    leaf = _ref(os.path.join(home2, "python", "basic", "get.json"))
    argv = rr._build_run_argv({"selector": {"files": [leaf]},
                               "flags": {"deploy": "ssh"}, "user": "u2"})
    assert _ref(os.path.join(home2, "_ssh", "cluster.json")) in argv
    assert _ref(os.path.join(home2, "_ssh", "global.json")) in argv


def test_snapshot_uses_selected_user(ws, monkeypatch, tmp_path):
    _bind(ws, "u1")
    _seed_user(ws, "u1")
    home2 = _seed_user(ws, "u2")
    leaf = _ref(os.path.join(home2, "python", "basic", "get.json"))
    idir = tmp_path / "instances"
    idir.mkdir()
    monkeypatch.setattr(inst_snapshot, "INSTANCES_DIR", str(idir))
    monkeypatch.setattr(instances, "INSTANCES_DIR", str(idir))
    iid = instances.new_id()
    snap = inst_snapshot.build(iid, "u2-snap", {
        "selector": {"files": [leaf]}, "flags": {"deploy": "ssh"},
        "user": "u2"})
    files = [f["path"] for f in json.load(open(os.path.join(
        str(idir), iid, "snapshot.json"), encoding="utf-8"))["files"]]
    assert _ref(os.path.join(home2, "_ssh", "cluster.json")) in files
    assert not any("/users/u1/" in p for p in files)
    assert snap["request"]["flags"]["cluster"].startswith(
        snap["dir"] + "/files/" + WS_NAME)
    assert snap["users_root"].endswith("/files/{}/hub/users".format(WS_NAME))


def test_instance_run_uses_snapshot_after_user_removed(ws, monkeypatch, tmp_path):
    """已创建实例的运行只读快照：活 hub 里的用户家目录消失也不影响。"""
    from webui.backend.routers import instances as ir

    _bind(ws, "u1")
    _seed_user(ws, "u1")
    home2 = _seed_user(ws, "u2")
    leaf = _ref(os.path.join(home2, "python", "basic", "get.json"))
    idir = tmp_path / "instances"
    idir.mkdir()
    monkeypatch.setattr(inst_snapshot, "INSTANCES_DIR", str(idir))
    monkeypatch.setattr(instances, "INSTANCES_DIR", str(idir))
    req = {"selector": {"files": [leaf]}, "flags": {"deploy": "ssh"},
           "user": "u2"}
    iid = instances.new_id()
    snap = inst_snapshot.build(iid, "u2-run", req)
    inst = instances.create(req, "u2-run", iid=iid, snapshot=snap)
    shutil.rmtree(home2)                 # 用户被移出 hub
    captured = {}

    class _FakeRun(object):
        def to_dict(self):
            return {"id": "r43", "status": "running"}

    class _FakeMgr(object):
        active = {}
        scheduler = None

        def start_benchmark(self, argv, meta=None, identities=None,
                            env_extra=None):
            captured.update(argv=argv, env=env_extra)
            return _FakeRun()

    monkeypatch.setattr(ir.runmgr, "MGR", _FakeMgr())
    monkeypatch.setattr(ir.conflicts, "run_identities", lambda root, flags: [])
    ir.api_instance_run(None, {}, inst["id"])
    assert captured["env"]["MC_CONFIGS_USERS_ROOT"].endswith(
        "/files/{}/hub/users".format(WS_NAME))
    assert any("/files/" in a for a in captured["argv"][1:])
