"""Run path layout shared by every scenario runner.

Pure layout: no engine/scenario/deployment names.  Remote paths are always
POSIX while local paths follow the host OS; mixing them was a real bug
(Windows orchestrator inserted a backslash into a bash path).
"""
import os
import posixpath

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
CONFIGS_DIR = os.path.join(ROOT, "configs")
RESULTS_DIR = os.path.join(ROOT, "outputs")

# ---------------------------------------------------------------------------
# Multi-user workspace (gitignored, inside the repo so snapshots/containers
# still work).  Absent pointer = legacy layout under configs/; present pointer
# = strict workspace mode.  Layout:
#
#   workspace/
#     .user                      # 工号（一行文本；MC_USER 覆盖）
#     hub/                       # clone of the internal config hub
#       users/<工号>/
#         env.mooncake.sh        # hand-tuned panel (runtime only)
#         _ssh/, _k8s/           # cluster/global/profile per channel
#         <engine>/<scenario>/*.json
#
# 个人的部署三件套、手调面板、场景配置全部住在 hub 用户家目录，workspace 本身
# 只剩 `.user` 指针与 hub clone。
# ---------------------------------------------------------------------------
WORKSPACE_DIR = os.path.join(ROOT, "workspace")


def workspace_dir():
    """个人 workspace 根（gitignored，位于仓库内）。"""
    return WORKSPACE_DIR


def user_pointer():
    """`workspace/.user` 路径（工号指针）。"""
    return os.path.join(WORKSPACE_DIR, ".user")


def hub_dir():
    """中心配置仓 clone 的本地路径。"""
    return os.path.join(WORKSPACE_DIR, "hub")


def hub_users_dir():
    """中心仓内的共享根：`hub/users/<工号>/...`。"""
    return os.path.join(hub_dir(), "users")


def user_config_home(ident=None):
    """个人配置家目录：`hub/users/<工号>/`（ident 缺省取当前工号）。"""
    ident = ident or workspace_user()
    if ident is None:
        return None
    return os.path.join(hub_users_dir(), ident)


def normalize_user(raw):
    """校验工号（目录名 + `@工号/` 引用片段）。

    只做文件名安全校验：工号不参与权限判断（团队内相互绝对信任），但不得
    含路径分隔符/空白，也不得以 `.` 开头，避免 `@../x` 之类越界。
    """
    ident = (raw or "").strip()
    if not ident:
        raise ValueError(
            "workspace 工号为空：检查环境变量 MC_USER 或文件 {}".format(
                user_pointer()))
    if (ident.startswith(".") or "/" in ident or "\\" in ident
            or any(ch.isspace() for ch in ident)):
        raise ValueError(
            "workspace 工号非法：{!r}（不得含空白/路径分隔符，不得以 . 开头；"
            "检查 MC_USER 或 {}）".format(raw, user_pointer()))
    return ident


def workspace_user():
    """当前工号；未启用 workspace 时返回 None。

    `MC_USER`（显式覆盖）优先于 `workspace/.user`。空文件/空环境变量属于
    配置错误（显式拒绝，不静默回退到旧布局）。
    """
    raw = os.environ.get("MC_USER")
    if raw is None:
        try:
            with open(user_pointer(), "r", encoding="utf-8") as f:
                raw = f.read()
        except FileNotFoundError:
            return None
    return normalize_user(raw)


def config_channel_dir(channel):
    """部署配置目录：workspace 严格模式仅用户家目录，旧布局兼容 configs/<channel>/。"""
    home = user_config_home()
    if home is not None:
        return os.path.join(home, channel)
    return os.path.join(CONFIGS_DIR, channel)


def default_deploy_config(name):
    """缺省部署配置路径：workspace 用户家目录 _ssh/<name>，旧布局 configs/<name>。"""
    home = user_config_home()
    if home is not None:
        return os.path.join(home, "_ssh", name)
    return os.path.join(CONFIGS_DIR, name)


def k8s_templates_dir():
    """k8s 模板缺省目录（workspace 模式仅用户家目录，不回退 configs/）。"""
    return os.path.join(config_channel_dir("_k8s"), "templates")


def is_under_configs(path):
    """路径是否位于仓库 configs/ 下（workspace 模式禁止读取）。"""
    target = os.path.realpath(path)
    root = os.path.realpath(CONFIGS_DIR)
    return target == root or target.startswith(root + os.sep)


def env_mooncake_path():
    """手调面板路径：workspace 模式用 hub 用户家目录副本，否则仓库模板。

    返回值可能不存在（面板是可选项，调用方按 `os.path.exists` 跳过）。
    workspace 模式下不回落到仓库模板：用户拥有自己的面板（随 hub 共享）。
    """
    home = user_config_home()
    if home is not None:
        return os.path.join(home, "env.mooncake.sh")
    return os.path.join(ROOT, "scripts", "env.mooncake.sh")


def remote_layout(globals_cfg, ts):
    """(remote_dir, remote_scripts, remote_log_dir) for one run.

    A pod workspace (when present) isolates the whole run inside the pod;
    otherwise the ssh remote dirs come from global.json verbatim.
    """
    workspace = globals_cfg.get("_pod_workspace")
    if workspace:
        remote_dir = workspace
        remote_scripts = posixpath.join(workspace, "scripts")
        remote_log_dir = posixpath.join(workspace, "logs", ts)
    else:
        remote_dir = globals_cfg["remote_dir"]
        remote_scripts = posixpath.join(remote_dir, "scripts")
        remote_log_dir = posixpath.join(
            globals_cfg["remote_results_dir"], ts, "logs")
    return remote_dir, remote_scripts, remote_log_dir


def local_log_dir(result_dir, cfg_name):
    import os
    return os.path.join(result_dir, "logs", cfg_name)


def remote_profiling_dir(remote_log_dir, cfg_name):
    """POSIX join for the remote per-config profiling dir."""
    return posixpath.join(remote_log_dir, "profiling", cfg_name)
