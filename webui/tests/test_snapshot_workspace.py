"""多用户 workspace 的 WebUI 侧：配置上架、继承预览、快照双根冻结。

覆盖 E-514：
- api_configs 在 workspace 模式下把 hub 用户家目录的部署三件套与场景配置上架；
- /api/config/chain 只展示用户链并展示 extends 后的生效配置（不读 configs/）；
- inst_snapshot 缺省部署目录与 k8s 模板切到 hub 用户家目录；快照只冻结用户链，
  manifest 记录 users_root，运行 env 同时设置 MC_CONFIGS_INHERIT_ROOT /
  MC_CONFIGS_USERS_ROOT（不读活 hub、不读仓库 configs/）；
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
    tpl_src = os.path.join(WEB_ROOT, "configs", "_k8s", "templates")
    tpl_dst = os.path.join(home, "_k8s", "templates")
    os.makedirs(tpl_dst, exist_ok=True)
    for fname in os.listdir(tpl_src):
        if fname.endswith(".tpl"):
            shutil.copy2(os.path.join(tpl_src, fname),
                         os.path.join(tpl_dst, fname))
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


def test_snapshot_freezes_user_chain_only(ws, monkeypatch):
    _base, home = ws
    leaf = os.path.join(home, "python", "basic", "get.json")
    iid = instances.new_id()
    snap = inst_snapshot.build(iid, "ws-snap",
                               {"selector": {"files": [_ref(leaf)]},
                                "flags": {"deploy": "ssh"}})
    root = os.path.join(str(inst_snapshot.INSTANCES_DIR), iid)
    files = [f["path"] for f in json.load(
        open(os.path.join(root, "snapshot.json"), encoding="utf-8"))["files"]]
    # 只冻结用户链（场景与用户 _configs.json），不得再冻结/读取框架链
    assert _ref(leaf) in files
    assert _ref(os.path.join(home, "python", "basic", "_configs.json")) in files
    assert "configs/python/basic/_configs.json" not in files
    assert "configs/python/_configs.json" not in files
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
    # 框架 configs/ 默认（client_node 等）不再混入
    assert "client_node" not in merged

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
    assert out["view"]["user"] == "u1"
    assert "python" not in out["categories"]      # 不混入框架 configs/
    assert _ref(os.path.join(home, "_ssh", "cluster.json")) in out["general"]
    key = "users/u1/python"
    assert key in out["categories"]
    store = out["categories"][key]["tree"]
    names = [os.path.basename(p) for d in store["dirs"]
             for p in d["files"]]
    assert "get.json" in names


def test_chain_preview_uses_user_chain_only(ws, monkeypatch):
    _base, home = ws
    monkeypatch.setattr(cr, "CONF_ROOTS",
                        [os.path.join(WEB_ROOT, "configs"),
                         core_paths.hub_users_dir()])
    leaf = os.path.join(home, "python", "basic", "get.json")
    out = cr.api_config_chain(None, {"path": [_ref(leaf)]})
    assert out["inherits"] is True
    defaults = [lv for lv in out["levels"] if lv["kind"] == "defaults"]
    sources = {lv["path"]: lv["source"] for lv in defaults}
    assert all(s == "user" for s in sources.values())
    assert "configs/python/basic/_configs.json" not in sources
    assert sources[_ref(os.path.join(home, "python", "basic",
                                     "_configs.json"))] == "user"
    effective = json.loads(out["effective"])
    assert effective["protocol"] == "tcp"
    assert effective["duration"] == 5
    assert effective["data_size"] == ["64KB"]
    assert "client_node" not in effective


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


def test_snapshot_uses_user_home_k8s_templates(ws):
    _base, home = ws
    _write(os.path.join(home, "_k8s", "cluster.json"),
           {"k8s": {"namespace": "mc-ws", "image": "img:1"}})
    _write(os.path.join(home, "python", "basic", "get.json"),
           {"engine": "python", "scenario": "basic", "duration": 5})
    leaf = os.path.join(home, "python", "basic", "get.json")
    iid = instances.new_id()
    snap = inst_snapshot.build(
        iid, "ws-tpl", {"selector": {"files": [_ref(leaf)]},
                        "flags": {"deploy": "k8s"}})
    root = os.path.join(str(inst_snapshot.INSTANCES_DIR), iid)
    manifest = json.load(open(os.path.join(root, "snapshot.json"),
                              encoding="utf-8"))
    assert len(manifest["templates"]) == 3
    assert all(t["source"].startswith(_ref(home) + "/_k8s/templates/")
               for t in manifest["templates"])
    assert all("configs/" not in t["source"]
               for t in manifest["templates"])


def _write_rank_recall_user_cfgs(home):
    """用户命名空间的 rank/recall 配置（身份由用户自己的 _configs.json 钉死）。"""
    _write(os.path.join(home, "kvtest", "_configs.json"), {"engine": "kvtest"})
    _write(os.path.join(home, "kvtest", "pipeline", "_configs.json"),
           {"scenario": "pipeline"})
    for wm in ("rank", "recall"):
        _write(os.path.join(home, "kvtest", "pipeline", "smoke", wm + ".json"),
               {"scenario": "pipeline", "work_mode": wm})


def _user_rank_recall_req(home):
    return {
        "selector": {"files": [
            _ref(os.path.join(home, "kvtest", "pipeline", "smoke",
                              "rank.json")),
            _ref(os.path.join(home, "kvtest", "pipeline", "smoke",
                              "recall.json"))]},
        "flags": {
            "deploy": "k8s", "launch_mode": "rank_recall",
            "rank_cluster": _ref(home) + "/_k8s/cluster.json",
            "rank_global": _ref(home) + "/_k8s/global.json",
            "recall_cluster": _ref(home) + "/_k8s/cluster.json",
            "recall_global": _ref(home) + "/_k8s/global.json",
            "profile": _ref(home) + "/_k8s/profile.json"},
        "user": "u1",
    }


def test_partition_configs_accepts_users_root(ws):
    """partition_configs 带 users_root 时用户命名空间自己的链生效（engine
    由用户 _configs.json 钉死）；调用后 env 还原不残留。"""
    _base, home = ws
    _write_rank_recall_user_cfgs(home)
    from scripts.run_rank_recall import partition_configs
    files = [os.path.join(home, "kvtest", "pipeline", "smoke", wm + ".json")
             for wm in ("rank", "recall")]
    groups = partition_configs(
        [], files, configs_root=os.path.join(WEB_ROOT, "configs"),
        users_root=core_paths.hub_users_dir())
    assert groups == {"rank": [files[0]], "recall": [files[1]]}
    assert "MC_CONFIGS_INHERIT_ROOT" not in os.environ
    assert "MC_CONFIGS_USERS_ROOT" not in os.environ


def test_rank_recall_instance_run_precheck_uses_snapshot_users_root(ws,
                                                                    monkeypatch):
    """个人账户配置快照 + rank_recall：运行预检传用户根，用户自己的
    _configs.json 钉死 engine（不依赖框架链）。"""
    _base, home = ws
    _write_rank_recall_user_cfgs(home)
    req = _user_rank_recall_req(home)
    iid = instances.new_id()
    snap = inst_snapshot.build(iid, "ws-rr", req)
    created = instances.create(req, "ws-rr", iid=iid, snapshot=snap)
    captured = {}

    class _FakeRun(object):
        def to_dict(self):
            return {"id": "rRR", "status": "running"}

    class _FakeMgr(object):
        active = {}
        scheduler = None

        def start_benchmark(self, argv, meta=None, identities=None,
                            env_extra=None):
            captured.update(argv=argv, env=env_extra)
            return _FakeRun()

    monkeypatch.setattr(ir.runmgr, "MGR", _FakeMgr())
    ir.api_instance_run(None, {}, created["id"])
    assert captured["env"]["MC_CONFIGS_USERS_ROOT"].endswith(
        "/files/{}/hub/users".format(WS_NAME))
    assert any("rank.json" in a for a in captured["argv"])
    assert any("recall.json" in a for a in captured["argv"])


def test_apply_image_tag_user_snapshot_patches_snapshot_copy(ws):
    """个人账户配置快照的 cluster（workspace/hub/users/<工号>/_k8s/...）也要
    被 image_tag 覆盖命中，且只改快照副本、不动活文件。"""
    _base, home = ws
    _write(os.path.join(home, "_k8s", "cluster.json"),
           {"k8s": {"image": "mooncake-runtime-x:oldtag"}})
    _write_rank_recall_user_cfgs(home)
    req = _user_rank_recall_req(home)
    iid = instances.new_id()
    snap = inst_snapshot.build(iid, "ws-tag", req)
    ir._apply_image_tag_override(snap, req, "fresh")
    snap_cluster = os.path.join(
        str(inst_snapshot.INSTANCES_DIR), iid, "files",
        _ref(os.path.join(home, "_k8s", "cluster.json")))
    out = json.load(open(snap_cluster, encoding="utf-8"))
    assert out["k8s"]["image"] == "mooncake-runtime-x:fresh"
    live = json.load(open(os.path.join(home, "_k8s", "cluster.json"),
                          encoding="utf-8"))
    assert live["k8s"]["image"] == "mooncake-runtime-x:oldtag"
