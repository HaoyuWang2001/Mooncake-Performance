"""多用户 workspace 的 WebUI 侧：配置上架、继承预览、快照双根冻结。

覆盖 E-514：
- api_configs 在 workspace 模式下把 hub 用户家目录的部署三件套与场景配置上架；
- /api/config/chain 走 _workload 双根（框架链 + 用户链）并展示 extends 后的生效配置；
- inst_snapshot 缺省部署目录切到 hub 用户家目录；快照同时冻结框架链与用户链，
  manifest 记录 users_root，运行 env 同时设置 MC_CONFIGS_INHERIT_ROOT /
  MC_CONFIGS_USERS_ROOT（不读活 hub）；
- 只设框架 override 时用户链禁用、@引用显式报错。
"""
import json
import os
import shutil
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from moonperf.config import _workload
from moonperf.core import paths as core_paths
from webui.backend import inst_snapshot, instances
from webui.backend.paths import ROOT as WEB_ROOT
from webui.backend.routers import configs as cr
from webui.backend.routers import instances as ir

WS_NAME = ".pytest-ws-b3"


def _write(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f)
    return path


def _ref(path):
    return os.path.relpath(path, WEB_ROOT).replace(os.sep, "/")


@pytest.fixture
def ws(monkeypatch, tmp_path):
    base = os.path.join(WEB_ROOT, WS_NAME)
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    for key in ("MC_USER", "MC_CONFIGS_INHERIT_ROOT", "MC_CONFIGS_USERS_ROOT"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(core_paths, "WORKSPACE_DIR", base)
    with open(os.path.join(base, ".user"), "w", encoding="utf-8") as f:
        f.write("u1\n")
    home = os.path.join(base, "hub", "users", "u1")
    for channel in ("_ssh", "_k8s"):
        for name in ("cluster", "global", "profile"):
            _write(os.path.join(home, channel, name + ".json"), {})
    _write(os.path.join(home, "python", "basic", "_configs.json"),
           {"protocol": "tcp"})
    _write(os.path.join(home, "python", "basic", "get.json"),
           {"engine": "python", "scenario": "basic", "duration": 5,
            "extends": "./base.json"})
    _write(os.path.join(home, "python", "basic", "base.json"),
           {"data_size": ["64KB"], "params": [{"num_clients": 1,
                                               "num_threads": 1}]})
    idir = tmp_path / "instances"
    idir.mkdir()
    monkeypatch.setattr(inst_snapshot, "INSTANCES_DIR", str(idir))
    monkeypatch.setattr(instances, "INSTANCES_DIR", str(idir))
    try:
        yield base, home
    finally:
        shutil.rmtree(base, ignore_errors=True)


def test_deploy_defaults_follow_user_home(ws):
    _base, home = ws
    flags = inst_snapshot.resolve_effective_flags({"deploy": "ssh"})
    assert flags["cluster"] == _ref(home) + "/_ssh/cluster.json"
    assert flags["global"] == _ref(home) + "/_ssh/global.json"
    assert flags["profile"] == _ref(home) + "/_ssh/profile.json"
    k8s = inst_snapshot.resolve_effective_flags({"deploy": "k8s"})
    assert k8s["cluster"] == _ref(home) + "/_k8s/cluster.json"


def test_snapshot_freezes_both_roots_and_env(ws, monkeypatch):
    _base, home = ws
    leaf = os.path.join(home, "python", "basic", "get.json")
    iid = instances.new_id()
    snap = inst_snapshot.build(iid, "ws-snap",
                               {"selector": {"files": [_ref(leaf)]},
                                "flags": {"deploy": "ssh"}})
    root = os.path.join(str(inst_snapshot.INSTANCES_DIR), iid)
    files = [f["path"] for f in json.load(
        open(os.path.join(root, "snapshot.json"), encoding="utf-8"))["files"]]
    # 用户链（含场景与 _configs.json）与框架链都被冻结
    assert _ref(leaf) in files
    assert _ref(os.path.join(home, "python", "basic", "_configs.json")) in files
    assert "configs/python/basic/_configs.json" in files
    # 快照 request 全部指向快照内文件
    assert snap["request"]["selector"]["files"][0].startswith(
        snap["dir"] + "/files/" + WS_NAME)
    assert snap["request"]["flags"]["cluster"].startswith(
        snap["dir"] + "/files/" + WS_NAME)
    # 双根：框架根 + 用户根都在快照内
    assert snap["configs_root"].endswith("/files/configs")
    assert snap["users_root"].endswith("/files/{}/hub/users".format(WS_NAME))

    # 运行期环境变量只指向快照，不读活 hub
    monkeypatch.setenv("MC_CONFIGS_INHERIT_ROOT",
                       os.path.join(WEB_ROOT, snap["configs_root"])
                       if not os.path.isabs(snap["configs_root"])
                       else snap["configs_root"])
    monkeypatch.setenv("MC_CONFIGS_USERS_ROOT",
                       os.path.join(WEB_ROOT, snap["users_root"])
                       if not os.path.isabs(snap["users_root"])
                       else snap["users_root"])
    merged = _workload._load(snap["request"]["selector"]["files"][0])
    assert merged["protocol"] == "tcp"          # 用户 _configs.json
    assert merged["duration"] == 5              # 自身
    assert merged["data_size"] == ["64KB"]      # extends 基线
    assert merged["engine"] == "python"

    # 快照后改活 hub 不影响已冻结实例
    _write(os.path.join(home, "python", "basic", "_configs.json"),
           {"protocol": "rdma"})
    assert _workload._load(
        snap["request"]["selector"]["files"][0])["protocol"] == "tcp"


def test_instance_run_sets_both_roots(ws, monkeypatch):
    _base, home = ws
    leaf = _ref(os.path.join(home, "python", "basic", "get.json"))
    req = {"selector": {"files": [leaf]}, "flags": {"deploy": "ssh"}}
    iid = instances.new_id()
    snap = inst_snapshot.build(iid, "ws-run", req)
    created = instances.create(req, "ws-run", iid=iid, snapshot=snap)
    captured = {}

    class _FakeRun(object):
        def to_dict(self):
            return {"id": "rWS", "status": "running"}

    class _FakeMgr(object):
        active = {}
        scheduler = None

        def start_benchmark(self, argv, meta=None, identities=None,
                            env_extra=None):
            captured.update(argv=argv, env=env_extra)
            return _FakeRun()

    monkeypatch.setattr(ir.runmgr, "MGR", _FakeMgr())
    ir.api_instance_run(None, {}, created["id"])
    env = captured["env"]
    assert env["MC_CONFIGS_INHERIT_ROOT"].endswith("/files/configs")
    assert env["MC_CONFIGS_USERS_ROOT"].endswith(
        "/files/{}/hub/users".format(WS_NAME))
    assert any(created["id"] in a and "/files/" in a
               for a in captured["argv"][1:])


def test_config_inventory_lists_user_namespace(ws, monkeypatch):
    _base, home = ws
    out = cr.api_configs(None, {})
    assert _ref(os.path.join(home, "_ssh", "cluster.json")) in out["general"]
    key = "users/u1/python"
    assert key in out["categories"]
    store = out["categories"][key]["tree"]
    names = [os.path.basename(p) for d in store["dirs"]
             for p in d["files"]]
    assert "get.json" in names


def test_chain_preview_merges_framework_and_user(ws, monkeypatch):
    _base, home = ws
    monkeypatch.setattr(cr, "CONF_ROOTS",
                        [os.path.join(WEB_ROOT, "configs"),
                         core_paths.hub_users_dir()])
    leaf = os.path.join(home, "python", "basic", "get.json")
    out = cr.api_config_chain(None, {"path": [_ref(leaf)]})
    assert out["inherits"] is True
    defaults = [lv for lv in out["levels"] if lv["kind"] == "defaults"]
    sources = {lv["path"]: lv["source"] for lv in defaults}
    assert sources["configs/python/basic/_configs.json"] == "framework"
    assert sources[_ref(os.path.join(home, "python", "basic",
                                     "_configs.json"))] == "user"
    effective = json.loads(out["effective"])
    assert effective["protocol"] == "tcp"
    assert effective["duration"] == 5
    assert effective["data_size"] == ["64KB"]


def test_framework_only_override_disables_user_chain(ws, monkeypatch):
    _base, home = ws
    monkeypatch.setenv("MC_CONFIGS_INHERIT_ROOT", os.path.join(WEB_ROOT,
                                                               "configs"))
    leaf = os.path.join(home, "python", "basic", "get.json")
    with pytest.raises(Exception, match="用户链已禁用"):
        _workload.expand_user_ref("@u2/python/basic/x.json")
    # 活 hub 里的用户链不参与合并
    cfg = _workload._load(leaf)
    assert cfg.get("protocol") is None
