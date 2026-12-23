"""mc-config：多用户 workspace / CodeHub 配置仓的本地生命周期。

git 只作为传输层，由本工具封装（用户不需要直接敲 pull/push）：

- ``init``   绑定工号、准备 hub clone、生成 ``users/<工号>/`` 骨架
             （部署三件套 + env.mooncake.sh + 场景目录）；
- ``sync``   结构化同步：别人目录取远端版本（本地改动直接被覆盖），自己目录
             保留本地状态；远端与本地同时改自己目录时显式拦截；
- ``push``   只提交 ``users/<工号>/``，其它路径显式拒绝；落后或待推送历史越界
             时先自动瘦身为「远端 + 仅自己目录净改动」再推；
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


def _status_entries(hub):
    """(code, path) 列表；code 为 porcelain 两位状态码（未跟踪为 "??"）。"""
    entries = []
    for line in _git_ok(hub, "status", "--porcelain",
                        "--untracked-files=all").splitlines():
        if not line.strip():
            continue
        code, body = line[:2], line[3:]
        if " -> " in body:
            old, new = body.split(" -> ", 1)
            paths = [old.strip('"'), new.strip('"')]
        else:
            paths = [body.strip('"')]
        for path in paths:
            entries.append((code, path))
    return entries


def _status_paths(hub):
    return [path for _code, path in _status_entries(hub)]


def _current_branch(hub):
    return _git_ok(hub, "rev-parse", "--abbrev-ref", "HEAD").strip()


def _origin_ref(hub):
    """上游远端跟踪 ref（origin/<branch>）；没有则显式报错。"""
    up = _upstream(hub)
    if up:
        return up
    ref = "origin/" + _current_branch(hub)
    if _git(hub, "rev-parse", "--verify", "--quiet", ref).returncode == 0:
        return ref
    raise ConfigError(
        "当前分支没有上游：先 `mc-config push` 建立 origin/<branch>")


def _ab_against(hub, ref):
    """(behind, ahead)：HEAD 相对给定远端跟踪 ref。"""
    out = _git_ok(hub, "rev-list", "--left-right", "--count",
                  "{}...HEAD".format(ref)).split()
    return int(out[0]), int(out[1])


def _changed_paths(hub, a, b, *pathspec):
    args = ["diff", "--name-only", "--no-renames", a, b]
    if pathspec:
        args += ["--", *pathspec]
    return [p for p in _git_ok(hub, *args).splitlines() if p.strip()]


def _merge_base(hub, a, b):
    proc = _git(hub, "merge-base", a, b)
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


def _rebase_own_dir(hub, user, keep_message=None):
    """把本地 hub 对齐到远端：别人目录取远端版本，自己目录保留本地状态。

    策略（结构化同步）：
    - 自己目录之外的路径一律取远端版本（本地未提交/已提交改动直接被覆盖）；
    - 自己目录仅单向远端改动（本地未动）→ 正常采纳远端；
    - 自己目录远端与本地同时改动 → ConfigError（本地工作区原样不动）；
    - 本地自己目录的已提交改动重放为单个提交，未提交改动经 stash 保留。

    返回 dict：``overwritten``（被远端覆盖的非自己目录路径）、
    ``kept``（是否为自己目录产生保留提交）、``origin_ref``。
    """
    root = "users/{}".format(user)
    prefix = root + "/"
    origin_ref = _origin_ref(hub)
    _git_ok(hub, "fetch", "origin")
    old_head = _git_ok(hub, "rev-parse", "HEAD").strip()
    target = _git_ok(hub, "rev-parse", origin_ref).strip()
    base = _merge_base(hub, old_head, target)
    if base is None:
        raise ConfigError(
            "本地 hub 与 {} 没有共同历史，无法同步".format(origin_ref))

    remote_own = _changed_paths(hub, base, target, root)
    local_committed_own = _changed_paths(hub, base, old_head, root)
    dirty_entries = _status_entries(hub)
    dirty_own = [p for _c, p in dirty_entries if _inside(p, prefix)]
    if remote_own and (local_committed_own or dirty_own):
        raise ConfigError(
            "自己目录与远端都有改动（{}），已中止同步：\n"
            "  远端改动：{}\n  本地改动：{}\n"
            "请人工确认保留哪一份（本地工作区未做任何改动）".format(
                root, ", ".join(remote_own),
                ", ".join(local_committed_own + dirty_own)))

    outside_committed = [p for p in _changed_paths(hub, base, old_head)
                         if not _inside(p, prefix)]
    overwritten = sorted(set(
        [p for _c, p in dirty_entries if not _inside(p, prefix)]
        + outside_committed))

    stash_made = False
    if dirty_own:
        _git_ok(hub, "stash", "push", "--include-untracked", "--quiet",
                "--", root)
        stash_made = True

    _git_ok(hub, "reset", "--hard", target)

    kept = False
    if local_committed_own:
        _git_ok(hub, "rm", "-r", "-q", "--ignore-unmatch", "--", root)
        if _git(hub, "cat-file", "-e",
                "{}:{}".format(old_head, root)).returncode == 0:
            _git_ok(hub, "checkout", old_head, "--", root)
        if _git_ok(hub, "diff", "--cached", "--name-only").strip():
            _git_ok(hub, "commit", "-m", keep_message or (
                "mc-config sync: keep {}".format(root)))
            kept = True

    if stash_made:
        proc = _git(hub, "stash", "pop", "--quiet")
        if proc.returncode != 0:
            raise ConfigError(
                "同步后恢复本地未提交改动失败（改动保留在 git stash 中）："
                "{}".format((proc.stderr or proc.stdout).strip()))

    return {"origin_ref": origin_ref, "kept": kept,
            "overwritten": overwritten}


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
    # 用户级继承链骨架：workspace 运行期只读用户家目录，configs/ 仅作模板来源
    configs_root = core_paths.CONFIGS_DIR
    for root, dirs, files in os.walk(configs_root):
        dirs[:] = sorted(d for d in dirs if not d.startswith("."))
        if "_configs.json" in files:
            src = os.path.join(root, "_configs.json")
            rel = os.path.relpath(src, configs_root)
            _copy(src, os.path.join(home, rel), "继承碎片模板")
    tpl_src = os.path.join(configs_root, "_k8s", "templates")
    if os.path.isdir(tpl_src):
        for fname in sorted(os.listdir(tpl_src)):
            if fname.endswith(".tpl"):
                _copy(os.path.join(tpl_src, fname),
                      os.path.join(home, "_k8s", "templates", fname),
                      "k8s 模板")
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
    user, hub = _require_ready()
    if _origin(hub) is None:
        raise ConfigError(
            "hub 未配置 origin：`mc-config init --remote <URL>`")
    _origin_ref(hub)
    before = _git_ok(hub, "rev-parse", "--short", "HEAD").strip()
    info = _rebase_own_dir(hub, user)
    after = _git_ok(hub, "rev-parse", "--short", "HEAD").strip()
    files = _changed_paths(hub, before, after)
    print("[ok] synced {} -> {}（{} 个文件）".format(
        before, after, len(files)))
    for path in files:
        print("  ~ {}".format(path))
    if info["overwritten"]:
        print("[ok] 已用远端版本覆盖本地非自己目录改动（{} 个文件）".format(
            len(info["overwritten"])))
        for path in info["overwritten"]:
            print("  ! {}".format(path))
    if info["kept"]:
        print("[ok] 已保留本地 users/{} 改动".format(user))


def cmd_push(args):
    user, hub = _require_ready()
    if _origin(hub) is None:
        raise ConfigError(
            "hub 未配置 origin：`mc-config init --remote <URL>`")
    prefix = "users/{}/".format(user)
    root = prefix.rstrip("/")

    def _outside():
        tracked, untracked = [], []
        for code, path in _status_entries(hub):
            if _inside(path, prefix):
                continue
            if code.strip() == "??":
                untracked.append(path)
            else:
                tracked.append(path)
        return tracked, untracked

    outside, outside_untracked = _outside()
    if outside:
        raise ConfigError(
            "只允许提交 {}；以下改动不属于该命名空间，请移走：\n{}".format(
                prefix, "\n".join("  " + p for p in outside)))
    for path in outside_untracked:
        print("[WARN] 忽略自己目录之外的未跟踪文件：{}".format(path))

    origin_ref = _origin_ref(hub)
    _git_ok(hub, "fetch", "origin")
    behind, ahead = _ab_against(hub, origin_ref)
    pending_outside = [p for p in _changed_paths(hub, origin_ref, "HEAD")
                       if not _inside(p, prefix)]
    merges = [c for c in _git_ok(
        hub, "rev-list", "--merges", "{}..HEAD".format(origin_ref)
    ).splitlines() if c.strip()]
    if behind > 0 or pending_outside or merges:
        _rebase_own_dir(hub, user, keep_message=(
            "mc-config push: update {}".format(root)))
        outside, _untracked = _outside()
        if outside:
            raise ConfigError(
                "对齐远端后仍有自己目录之外的未提交改动，拒绝推送：\n"
                + "\n".join("  " + p for p in outside))
        behind, ahead = _ab_against(hub, origin_ref)
        if behind > 0:
            raise ConfigError(
                "origin 在本次操作期间继续前进（落后 {} 个提交），请重试 "
                "`mc-config push`".format(behind))

    own_changes = [p for p in _status_paths(hub) if _inside(p, prefix)]
    if not own_changes and ahead == 0:
        print("[ok] 没有需要推送的改动（{}）".format(prefix))
        return

    if own_changes:
        _git_ok(hub, "add", "--", root)
        staged = [p for p in _git_ok(hub, "diff", "--cached", "--name-only")
                  .splitlines() if p.strip()]
        outside = [p for p in staged if not _inside(p, prefix)]
        if outside:
            raise ConfigError("暂存区出现命名空间之外的路径：\n"
                              + "\n".join("  " + p for p in outside))
        if staged:
            message = args.message or (
                "mc-config push: update {} ({} files)".format(
                    root, len(staged)))
            _git_ok(hub, "commit", "-m", message)

    pending = [p for p in _changed_paths(hub, origin_ref, "HEAD")
               if not _inside(p, prefix)]
    if pending:
        raise ConfigError(
            "待推送历史含自己目录之外的改动，已拒绝推送：\n"
            + "\n".join("  " + p for p in pending))
    pushed_files = _changed_paths(hub, origin_ref, "HEAD")
    if _upstream(hub) is None:
        _git_ok(hub, "push", "-u", "origin", "HEAD")
    else:
        _git_ok(hub, "push")
    print("[ok] 已推送 {}（{} 个文件）".format(root, len(pushed_files)))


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

    p_sync = sub.add_parser(
        "sync", help="结构化同步 hub（别人目录跟随远端，自己目录保留本地）")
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
