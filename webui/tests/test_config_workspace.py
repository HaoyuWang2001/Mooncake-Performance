"""配置 workspace：工号解析、双根继承、extends 派生、@工号 引用、状态机。

覆盖 E-510（批次 A）：
- `workspace/.user` / `MC_USER` -> 工号；非法工号显式拒绝；
- `.user` 不存在 = 旧布局（configs/），存在 = workspace 严格模式（部署三件套
  取 workspace/<channel>/，缺失硬报错，不回落到 configs/）；
- 用户场景只叠用户自己的同级链，不读取仓库 configs/（local 才用框架链）；
- `extends` 相对路径 / `@工号/` 引用 / 列表顺序 / 环检测 / 限深 / 身份冲突；
- `@工号/<路径>` 展开为中心仓内路径，越界显式拒绝；
- `env.mooncake.sh` 优先取 hub 用户家目录副本（users/<工号>/）。
"""
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from moonperf.config import ConfigError, _cli, _workload
from moonperf.core import paths
from moonperf.deployments import payloads


@pytest.fixture(autouse=True)
def workspace(monkeypatch, tmp_path):
    """每个测试独占一个临时 workspace，隔离环境变量。"""
    monkeypatch.delenv("MC_CONFIGS_INHERIT_ROOT", raising=False)
    monkeypatch.delenv("MC_USER", raising=False)
    ws = os.path.join(str(tmp_path), "workspace")
    os.makedirs(ws)
    monkeypatch.setattr(paths, "WORKSPACE_DIR", ws)
    return ws


def _write(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f)
    return path


def _user_file(ws, ident, engine, scenario, name, obj):
    return _write(os.path.join(ws, "hub", "users", ident, engine, scenario,
                               name), obj)


def _deploy(base, channel, names=("cluster", "global", "profile")):
    out = {}
    for name in names:
        out[name] = _write(os.path.join(base, channel, name + ".json"), {})
    return out


def _home(ws, ident="u1"):
    """hub 用户家目录：所有个人配置（三件套/面板/场景）都在这里。"""
    return os.path.join(ws, "hub", "users", ident)


def _user_deploy(ws, ident="u1", channel="_ssh",
                 names=("cluster", "global", "profile")):
    return _deploy(_home(ws, ident), channel, names)


def _pointer(ws, ident="u1"):
    with open(os.path.join(ws, ".user"), "w", encoding="utf-8") as f:
        f.write(ident + "\n")


def _user_chain(ws, ident="u1"):
    """最小用户级 _configs.json 链（钉死 python/basic 身份，替代旧框架链）。"""
    _write(os.path.join(ws, "hub", "users", ident, "python", "_configs.json"),
           {"engine": "python"})
    _write(os.path.join(ws, "hub", "users", ident, "python", "basic",
                        "_configs.json"),
           {"scenario": "basic"})
    _write(os.path.join(ws, "hub", "users", ident, "python", "pipeline",
                        "_configs.json"),
           {"scenario": "pipeline"})


def _argv_config(path):
    """最小可解析 argv：只给选择器，部署三件套走模式默认值。"""
    return ["--config", path]


# ---------------------------------------------------------------------------
# 工号解析
# ---------------------------------------------------------------------------
def test_workspace_user_pointer_and_env_override(workspace, monkeypatch):
    assert paths.workspace_user() is None
    _pointer(workspace, "  12345 ")
    assert paths.workspace_user() == "12345"
    monkeypatch.setenv("MC_USER", "u9")
    assert paths.workspace_user() == "u9"


@pytest.mark.parametrize("raw", ["", "   ", "../evil", "a/b", "a b", ".hidden"])
def test_invalid_workspace_user_rejected(workspace, raw):
    _pointer(workspace, raw)
    with pytest.raises(ValueError, match="工号"):
        paths.workspace_user()


def test_empty_mc_user_is_explicit_error(workspace, monkeypatch):
    monkeypatch.setenv("MC_USER", "")
    with pytest.raises(ValueError, match="工号"):
        paths.workspace_user()


# ---------------------------------------------------------------------------
# 状态机：旧布局不变 / workspace 严格模式
# ---------------------------------------------------------------------------
def test_legacy_mode_keeps_configs_defaults(workspace, tmp_path, monkeypatch):
    # 旧布局：默认部署目录仍是仓库 configs/<channel>/（不因 workspace 模块改道）
    configs = os.path.join(str(tmp_path), "configs")
    _deploy(configs, "_ssh")
    monkeypatch.setattr(_workload, "CONFIGS_DIR", configs)
    leaf = _write(os.path.join(str(tmp_path), "leaf.json"), {})
    args, _ = _cli._parse(_argv_config(leaf))
    assert args.deploy_dir == os.path.join(configs, "_ssh")


def test_workspace_mode_defaults_under_workspace(workspace, tmp_path):
    _pointer(workspace)
    _user_deploy(workspace)
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json", {})
    args, cfg_paths = _cli._parse(_argv_config(leaf))
    home = _home(workspace)
    assert args.deploy_dir == os.path.join(home, "_ssh")
    assert args.cluster == os.path.join(home, "_ssh", "cluster.json")
    assert cfg_paths == [leaf]


def test_workspace_mode_respects_channel(workspace, tmp_path):
    _pointer(workspace)
    _user_deploy(workspace, channel="_k8s")
    leaf = _write(os.path.join(str(tmp_path), "leaf.json"), {})
    args, _ = _cli._parse(["--k8s", "--config", leaf])
    assert args.deploy_dir == os.path.join(_home(workspace), "_k8s")


def test_workspace_missing_deploy_config_is_hard_error(workspace, tmp_path):
    _pointer(workspace)
    _user_deploy(workspace, names=("global", "profile"))
    leaf = _write(os.path.join(str(tmp_path), "leaf.json"), {})
    with pytest.raises(ConfigError) as exc:
        _cli._parse(_argv_config(leaf))
    msg = str(exc.value)
    assert "user namespace" in msg and "mc-config sync" in msg
    assert os.path.join("hub", "users", "u1", "_ssh", "cluster.json") in msg
    # 模板仍在仓库 configs/ 下（只借模板路径，不跨根读取旧配置）
    assert os.path.join("configs", "_ssh", "cluster.example.json") in msg


# ---------------------------------------------------------------------------
# 双根继承
# ---------------------------------------------------------------------------
def test_user_namespace_uses_only_own_chain(workspace):
    _pointer(workspace)
    _write(os.path.join(workspace, "hub", "users", "u1", "_configs.json"),
           {"id_level": 1})
    _write(os.path.join(workspace, "hub", "users", "u1", "python",
                        "_configs.json"), {"engine": "python",
                                           "engine_level": 2})
    _write(os.path.join(workspace, "hub", "users", "u1", "python", "basic",
                        "_configs.json"), {"scenario": "basic",
                                           "scenario_level": 3,
                                           "duration": 11})
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json",
                      {"duration": 99})
    cfg = _workload._load(leaf)
    assert cfg["engine"] == "python" and cfg["scenario"] == "basic"
    # 用户命名空间三级链全部生效，文件体最后覆盖
    assert (cfg["id_level"], cfg["engine_level"]) == (1, 2)
    assert cfg["scenario_level"] == 3
    assert cfg["duration"] == 99
    # workspace 模式不读取仓库 configs/：框架链的默认（protocol/client_node…）
    # 不得出现在生效配置里
    assert "protocol" not in cfg
    assert "client_node" not in cfg
    assert "key_count" not in cfg


def test_user_extends_rejects_repo_configs_reference(workspace):
    _pointer(workspace)
    _user_chain(workspace)
    target = os.path.relpath(
        os.path.join(ROOT, "configs", "python", "basic", "get.json"),
        os.path.join(workspace, "hub", "users", "u1", "python", "basic"))
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json",
                      {"extends": target})
    with pytest.raises(ConfigError, match="configs/"):
        _workload._load(leaf)


def test_k8s_templates_default_user_home_in_workspace(workspace):
    from moonperf.deployments.k8s import lifecycle
    local = os.path.join(ROOT, "configs", "_k8s", "templates")
    assert paths.k8s_templates_dir() == local
    _pointer(workspace)
    home_tpl = os.path.join(_home(workspace), "_k8s", "templates")
    os.makedirs(home_tpl, exist_ok=True)
    assert paths.k8s_templates_dir() == home_tpl
    pod = os.path.join(home_tpl, "benchmark-pod.yaml.tpl")
    with open(pod, "w", encoding="utf-8") as f:
        f.write("user-home-template\n")
    assert lifecycle._pod_template_path({}) == pod
    # 显式指向仓库 configs/ 的模板在 workspace 模式下被拒绝
    with pytest.raises(RuntimeError, match="configs/"):
        lifecycle._pod_template_path(
            {"k8s": {"template": "configs/_k8s/templates/benchmark-pod.yaml.tpl"}})


def test_rebuild_live_roots_follow_workspace(workspace):
    from moonperf.report import rebuild
    assert rebuild._live_cfg_roots() == [rebuild.CONFIGS_DIR]
    _pointer(workspace)
    home = _home(workspace)
    os.makedirs(home, exist_ok=True)
    assert rebuild._live_cfg_roots() == [home]
    assert rebuild.CONFIGS_DIR not in rebuild._live_cfg_roots()


def test_user_scenario_must_mirror_engine_scenario_layout(workspace):
    _pointer(workspace)
    leaf = _write(os.path.join(workspace, "hub", "users", "u1", "misc",
                               "leaf.json"),
                  {"engine": "python", "scenario": "basic"})
    with pytest.raises(ConfigError, match="镜像"):
        _workload._load(leaf)


def test_snapshot_override_disables_user_chain(workspace, monkeypatch,
                                               tmp_path):
    _pointer(workspace)
    _write(os.path.join(workspace, "hub", "users", "u1", "python", "basic",
                        "_configs.json"), {"user_only": True})
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json",
                      {"engine": "python", "scenario": "basic"})
    snapshot = os.path.join(str(tmp_path), "snapshot")
    os.makedirs(snapshot)
    monkeypatch.setenv("MC_CONFIGS_INHERIT_ROOT", snapshot)
    cfg = _workload._load(leaf)
    # 快照根是唯一继承根：用户链与框架链都不生效
    assert "user_only" not in cfg and "protocol" not in cfg


# ---------------------------------------------------------------------------
# extends 派生
# ---------------------------------------------------------------------------
def test_extends_relative_and_user_reference(workspace):
    _pointer(workspace)
    _user_chain(workspace)
    _user_file(workspace, "u1", "python", "basic", "base.json",
               {"duration": 30, "writer": {"num_threads": 2}})
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json",
                      {"extends": "./base.json", "duration": 99})
    cfg = _workload._load(leaf)
    assert cfg["duration"] == 99                 # 派生文件赢
    assert cfg["writer"]["num_threads"] == 2     # 基线补默认
    assert "extends" not in cfg                  # 指令本身不落地

    shared = _user_file(workspace, "u2", "python", "basic", "shared.json",
                        {"duration": 7, "writer": {"num_threads": 4}})
    leaf2 = _user_file(workspace, "u1", "python", "basic", "leaf2.json",
                       {"extends": ["@u2/python/basic/shared.json",
                                    "./base.json"]})
    cfg2 = _workload._load(leaf2)
    assert cfg2["writer"]["num_threads"] == 2    # 后者覆盖前者（列表顺序）
    assert cfg2["duration"] == 30
    assert shared and leaf2


def test_extends_empty_list_is_explicit_noop(workspace):
    _pointer(workspace)
    _user_chain(workspace)
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json",
                      {"extends": [], "duration": 5})
    assert _workload._load(leaf)["duration"] == 5


@pytest.mark.parametrize("value", [{"a": 1}, 3, ["ok", ""], [None]])
def test_extends_bad_shape_rejected(workspace, value):
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json",
                      {"extends": value})
    with pytest.raises(ConfigError, match="extends"):
        _workload._load(leaf)


def test_extends_cycle_detected(workspace):
    _user_file(workspace, "u1", "python", "basic", "a.json",
               {"extends": "./b.json"})
    b = _user_file(workspace, "u1", "python", "basic", "b.json",
                   {"extends": "./a.json"})
    with pytest.raises(ConfigError, match="循环"):
        _workload._load(b)


def test_extends_depth_limit(workspace, monkeypatch):
    monkeypatch.setattr(_workload, "_EXTENDS_MAX_DEPTH", 2)
    _user_file(workspace, "u1", "python", "basic", "c.json", {"duration": 1})
    _user_file(workspace, "u1", "python", "basic", "b.json",
               {"extends": "./c.json"})
    a = _user_file(workspace, "u1", "python", "basic", "a.json",
                   {"extends": "./b.json"})
    with pytest.raises(ConfigError, match="层级超过"):
        _workload._load(a)


def test_extends_identity_conflict_rejected(workspace):
    _pointer(workspace)
    _user_chain(workspace)
    _user_file(workspace, "u1", "python", "pipeline", "base.json", {})
    leaf = _user_file(workspace, "u1", "python", "basic", "leaf.json",
                      {"extends": "../pipeline/base.json"})
    with pytest.raises(ConfigError, match="scenario"):
        _workload._load(leaf)


# ---------------------------------------------------------------------------
# @工号 引用
# ---------------------------------------------------------------------------
def test_user_reference_expands_to_hub_path(workspace):
    _pointer(workspace)
    _user_deploy(workspace)
    shared = _user_file(workspace, "u2", "python", "basic", "x.json", {})
    args, cfg_paths = _cli._parse(["--config", "@u2/python/basic/x.json"])
    assert cfg_paths == [shared]
    assert args.deploy_dir == os.path.join(_home(workspace), "_ssh")


def test_user_reference_dir_is_expanded(workspace):
    _pointer(workspace)
    _user_deploy(workspace)
    _user_file(workspace, "u2", "python", "basic", "a.json", {})
    _user_file(workspace, "u2", "python", "basic", "b.json", {})
    _, cfg_paths = _cli._parse(["--config-dir", "@u2/python/basic"])
    assert sorted(os.path.basename(p) for p in cfg_paths) == ["a.json",
                                                              "b.json"]


@pytest.mark.parametrize("ref", ["@u1", "@u1/", "@", "@/x"])
def test_user_reference_requires_path(workspace, ref):
    with pytest.raises(ConfigError, match="@"):
        _workload.expand_user_ref(ref)


def test_user_reference_traversal_rejected(workspace):
    with pytest.raises(ConfigError, match="越界"):
        _workload.expand_user_ref("@u1/../../evil.json")


def test_missing_user_reference_hints_sync(workspace):
    _pointer(workspace)
    _user_deploy(workspace)
    with pytest.raises(ConfigError) as exc:
        _cli._parse(["--config", "@u9/python/basic/x.json"])
    assert "@u9/python/basic/x.json" in str(exc.value)
    assert "mc-config sync" in str(exc.value)


# ---------------------------------------------------------------------------
# env.mooncake.sh 归属
# ---------------------------------------------------------------------------
def test_env_panel_prefers_workspace_copy(workspace):
    legacy = os.path.join(ROOT, "scripts", "env.mooncake.sh")
    assert paths.env_mooncake_path() == legacy
    _pointer(workspace)
    expected = os.path.join(_home(workspace), "env.mooncake.sh")
    assert paths.env_mooncake_path() == expected
    assert payloads.env_mooncake_path() == expected


def test_env_panel_hub_allowlist_and_user_view(workspace):
    """env.mooncake.sh：仓库与 hub 用户家目录副本可写，其余 scripts/ 拒绝；
    ?user=<工号> 视图返回该用户家目录的 env 路径与通用配置落点目录。"""
    from webui.backend.routers import configs as cfg_router
    _pointer(workspace)
    home = _home(workspace, "u1")
    os.makedirs(home, exist_ok=True)
    env = os.path.join(home, "env.mooncake.sh")
    with open(env, "w", encoding="utf-8") as f:
        f.write("export A=1\n")
    assert cfg_router._is_env_panel(cfg_router._repo_ref(env)) is True
    assert cfg_router._is_env_panel("scripts/env.mooncake.sh") is True
    assert cfg_router._is_env_panel("scripts/run_kvtest.sh") is False
    assert cfg_router._is_env_panel(os.path.join(home, "other.sh")) is False
    d = cfg_router.api_configs(None, {"user": ["u1"]})
    assert d["env"]["path"] == cfg_router._repo_ref(env)
    assert d["env"]["exists"] is True
    assert d["general_dirs"]["_ssh"].endswith("/_ssh/")
    assert "users/u1/" in d["general_dirs"]["_ssh"]
