"""mc-config：多用户 workspace / CodeHub 配置仓的本地生命周期。

git 只作为传输层，由本工具封装（用户不需要直接敲 pull/push）：

- ``init``   绑定工号、准备 hub clone、生成 ``users/<工号>/`` 骨架
             （部署三件套 + env.mooncake.sh + 场景目录）；
- ``sync``   把 hub 更新到 origin 的最新（``pull --ff-only``，脏工作区硬报错）；
- ``push``   只提交 ``users/<工号>/``，其它路径显式拒绝；
- ``whoami`` 工号 / hub 路径 / origin / ahead-behind。

URL 不内置：``init --remote <URL>`` 由用户注入；没有 URL 时在本地
``git init``，之后再用 ``init --remote`` 绑定。CodeHub 不可达只影响
sync/push，运行 benchmark 仍只读本地文件。

服务端 pre-receive 只能做结构兜底（CodeHub 不提供推送者身份），“只写自己
命名空间”由本工具的 ``push`` 保证。
"""
import argparse
import os
import shutil
import subprocess
import sys

from moonperf.config import ConfigError
from moonperf.core import paths as core_paths

CHANNELS = ("_ssh", "_k8s")
DEPLOY_FILES = ("cluster", "global", "profile")
SCENARIO_DIRS = (
    ("python", "basic"),
    ("python", "pipeline"),
    ("kvtest", "basic"),
    ("kvtest", "pipeline"),
)


# ---------------------------------------------------------------------------
# git 原语（全部 capture，失败转 ConfigError）
# ---------------------------------------------------------------------------
def _git(hub, *args):
    # git 全程 UTF-8：不显式钉死编码时 Windows 会按区域编码（如 GBK）解码
    # 中文提交信息/路径，直接抛 UnicodeDecodeError。
    return subprocess.run(["git", "-C", hub, *args],
                          capture_output=True, text=True,
                          encoding="utf-8", errors="replace")


def _git_ok(hub, *args):
    proc = _git(hub, *args)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise ConfigError("git {} 失败：{}".format(" ".join(args), detail))
    return proc.stdout


def _repo(hub):
    return os.path.isdir(os.path.join(hub, ".git"))


def _origin(hub):
    proc = _git(hub, "remote", "get-url", "origin")
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


def _upstream(hub):
    proc = _git(hub, "rev-parse", "--abbrev-ref", "--symbolic-full-name",
                "@{u}")
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


def _ahead_behind(hub):
    """(behind, ahead)；没有上游返回 None。"""
    if _upstream(hub) is None:
        return None
    out = _git_ok(hub, "rev-list", "--left-right", "--count",
                  "@{u}...HEAD").split()
    return int(out[0]), int(out[1])


def _status_paths(hub):
    paths = []
    for line in _git_ok(hub, "status", "--porcelain",
                        "--untracked-files=all").splitlines():
        if not line.strip():
            continue
        body = line[3:]
        if " -> " in body:
            old, new = body.split(" -> ", 1)
            paths.extend([old.strip('"'), new.strip('"')])
        else:
            paths.append(body.strip('"'))
    return paths


def _inside(path, prefix):
    return path == prefix.rstrip("/") or path.startswith(prefix)


def _require_ready():
    user = core_paths.workspace_user()
    if user is None:
        raise ConfigError(
            "尚未初始化 workspace：先运行 `mc-config init --user <工号>`")
    hub = core_paths.hub_dir()
    if not _repo(hub):
        raise ConfigError(
            "hub 不是 git 仓库：{}（先运行 `mc-config init`）".format(hub))
    return user, hub


# ---------------------------------------------------------------------------
# init
# ---------------------------------------------------------------------------
def _bind_user(ident):
    pointer = core_paths.user_pointer()
    if os.path.isfile(pointer):
        try:
            with open(pointer, "r", encoding="utf-8") as f:
                bound = core_paths.normalize_user(f.read())
        except (OSError, ValueError):
            bound = None
        if bound is not None and bound != ident:
            raise ConfigError(
                "workspace 已绑定工号 {!r}；换工号请先删除 {}".format(
                    bound, pointer))
    os.makedirs(core_paths.workspace_dir(), exist_ok=True)
    with open(pointer, "w", encoding="utf-8") as f:
        f.write(ident + "\n")


def _prepare_hub(remote):
    hub = core_paths.hub_dir()
    if _repo(hub):
        return hub, False
    if remote:
        if os.path.isdir(hub) and os.listdir(hub):
            raise ConfigError(
                "hub 目录非空且不是 git 仓库，无法 clone：{}（先移走或清空）"
                .format(hub))
        os.makedirs(os.path.dirname(hub), exist_ok=True)
        proc = subprocess.run(["git", "clone", remote, hub],
                              capture_output=True, text=True,
                              encoding="utf-8", errors="replace")
        if proc.returncode != 0:
            raise ConfigError("git clone 失败：{}".format(
                (proc.stderr or proc.stdout).strip()))
        return hub, True
    os.makedirs(hub, exist_ok=True)
    _git_ok(hub, "init", "-b", "main")
    return hub, True


def _scaffold(ident):
    home = os.path.join(core_paths.hub_users_dir(), ident)
    created = []

    def _copy(src, dst, what):
        if os.path.exists(dst):
            return
        if not os.path.isfile(src):
            raise ConfigError("模板缺失（{}）：{}".format(what, src))
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)
        created.append(os.path.relpath(dst, core_paths.hub_dir()))

    for channel in CHANNELS:
        for name in DEPLOY_FILES:
            _copy(os.path.join(core_paths.CONFIGS_DIR, channel,
                               name + ".example.json"),
                  os.path.join(home, channel, name + ".json"),
                  "部署模板")
    _copy(os.path.join(core_paths.ROOT, "scripts", "env.mooncake.sh"),
          os.path.join(home, "env.mooncake.sh"), "手调面板")
    for engine, scenario in SCENARIO_DIRS:
        os.makedirs(os.path.join(home, engine, scenario), exist_ok=True)
    return home, created


def cmd_init(args):
    ident = args.user
    if ident is None:
        try:
            ident = core_paths.workspace_user()
        except ValueError:
            ident = None
    if ident is None:
        raise ConfigError(
            "缺少工号：`mc-config init --user <工号>`（或设置 MC_USER）")
    ident = core_paths.normalize_user(ident)
    _bind_user(ident)

    hub, fresh = _prepare_hub(args.remote)
    if args.remote:
        current = _origin(hub)
        if current is None:
            _git_ok(hub, "remote", "add", "origin", args.remote)
        elif current != args.remote:
            _git_ok(hub, "remote", "set-url", "origin", args.remote)

    home, created = _scaffold(ident)
    prefix = "users/" + ident
    # 只提交本次 init 新生成的文件，不替用户提交他们已有的改动
    if created:
        _git_ok(hub, "add", "--", *created)
    staged = [p for p in _git_ok(hub, "diff", "--cached", "--name-only")
              .splitlines() if p.strip()]
    committed = False
    if staged:
        _git_ok(hub, "commit", "-m", "mc-config init: {}".format(prefix))
        committed = True

    pushed = False
    if committed and _origin(hub):
        if _upstream(hub) is None:
            _git_ok(hub, "push", "-u", "origin", "HEAD")
        else:
            _git_ok(hub, "push")
        pushed = True

    print("[ok] 工号 {}".format(ident))
    print("[ok] hub {}{}".format(
        hub, "（新建）" if fresh else ""))
    print("[ok] origin {}".format(_origin(hub) or "(本地仓库，未绑定远端)"))
    print("[ok] 用户家目录 {}（新生成 {} 个文件）".format(home, len(created)))
    if committed:
        print("[ok] 已提交{}".format("并推送" if pushed else
                                     "（未推送：无 origin）"))
    else:
        print("[ok] 无新增文件，未提交")


# ---------------------------------------------------------------------------
# sync / push / whoami
# ---------------------------------------------------------------------------
def cmd_sync(args):
    _user, hub = _require_ready()
    if _origin(hub) is None:
        raise ConfigError(
            "hub 未配置 origin：`mc-config init --remote <URL>`")
    if _upstream(hub) is None:
        raise ConfigError(
            "当前分支没有上游：先 `mc-config push` 建立 origin/<branch>")
    dirty = _git_ok(hub, "status", "--porcelain",
                    "--untracked-files=all").strip()
    if dirty:
        raise ConfigError(
            "hub 工作区有未提交改动，先 `mc-config push`（或清理）：\n"
            + dirty)
    before = _git_ok(hub, "rev-parse", "--short", "HEAD").strip()
    _git_ok(hub, "pull", "--ff-only")
    after = _git_ok(hub, "rev-parse", "--short", "HEAD").strip()
    files = [p for p in _git_ok(hub, "diff", "--name-only", before, after)
             .splitlines() if p.strip()]
    print("[ok] synced {} -> {}（{} 个文件）".format(
        before, after, len(files)))
    for path in files:
        print("  ~ {}".format(path))


def cmd_push(args):
    user, hub = _require_ready()
    if _origin(hub) is None:
        raise ConfigError(
            "hub 未配置 origin：`mc-config init --remote <URL>`")
    prefix = "users/{}/".format(user)
    changes = _status_paths(hub)
    outside = [p for p in changes if not _inside(p, prefix)]
    if outside:
        raise ConfigError(
            "只允许提交 {}；以下改动不属于该命名空间，请移走：\n{}".format(
                prefix, "\n".join("  " + p for p in outside)))
    if not changes:
        print("[ok] 没有需要推送的改动（{}）".format(prefix))
        return

    _git_ok(hub, "add", "--", prefix.rstrip("/"))
    staged = [p for p in _git_ok(hub, "diff", "--cached", "--name-only")
              .splitlines() if p.strip()]
    outside = [p for p in staged if not _inside(p, prefix)]
    if outside:
        raise ConfigError("暂存区出现命名空间之外的路径：\n"
                          + "\n".join("  " + p for p in outside))

    ab = _ahead_behind(hub)
    if ab and ab[0] > 0:
        raise ConfigError(
            "落后 origin {} 个提交：先 `mc-config sync`".format(ab[0]))

    message = args.message or (
        "mc-config push: update {} ({} files)".format(
            prefix.rstrip("/"), len(staged)))
    _git_ok(hub, "commit", "-m", message)
    if _upstream(hub) is None:
        _git_ok(hub, "push", "-u", "origin", "HEAD")
    else:
        _git_ok(hub, "push")
    print("[ok] 已推送 {}（{} 个文件）".format(prefix.rstrip("/"),
                                              len(staged)))


def cmd_whoami(args):
    try:
        user = core_paths.workspace_user()
    except ValueError as exc:
        raise ConfigError(str(exc))
    hub = core_paths.hub_dir()
    print("工号: {}".format(user or "(未初始化)"))
    print("workspace: {}".format(core_paths.workspace_dir()))
    print("hub: {}{}".format(hub, "" if _repo(hub) else "（不是 git 仓库）"))
    if _repo(hub):
        print("origin: {}".format(_origin(hub) or "(未配置)"))
        branch = _git_ok(hub, "rev-parse", "--abbrev-ref", "HEAD").strip()
        print("branch: {}".format(branch))
        ab = _ahead_behind(hub)
        if ab is None:
            print("upstream: (未设置)")
        else:
            print("ahead/behind: {}/{}".format(ab[1], ab[0]))
        dirty = _git_ok(hub, "status", "--porcelain",
                        "--untracked-files=all").strip()
        print("working tree: {}".format("dirty" if dirty else "clean"))
    if user:
        home = os.path.join(core_paths.hub_users_dir(), user)
        print("用户家目录: {}{}".format(
            home, "" if os.path.isdir(home) else "（缺失：跑 init）"))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="mc-config",
        description="多用户 workspace / CodeHub 配置仓的本地管理")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="绑定工号并生成用户家目录骨架")
    p_init.add_argument("--user", help="工号（缺省取 MC_USER 或 .user）")
    p_init.add_argument("--remote", help="CodeHub 仓 clone URL（缺省本地 git init）")
    p_init.set_defaults(func=cmd_init)

    p_sync = sub.add_parser("sync", help="拉取 hub 更新（pull --ff-only）")
    p_sync.set_defaults(func=cmd_sync)

    p_push = sub.add_parser("push", help="只提交并推送 users/<工号>/")
    p_push.add_argument("-m", "--message", help="提交说明")
    p_push.set_defaults(func=cmd_push)

    p_who = sub.add_parser("whoami", help="显示工号与 hub 状态")
    p_who.set_defaults(func=cmd_whoami)

    args = parser.parse_args(argv)
    try:
        args.func(args)
        return 0
    except (ConfigError, ValueError) as exc:
        print("[ERROR] {}".format(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
