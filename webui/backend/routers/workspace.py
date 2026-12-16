#!/usr/bin/env python3
"""workspace router：WebUI 里的多用户 workspace / CodeHub 生命周期。

    GET  /api/workspace/status  用户列表、绑定工号、hub 状态
    POST /api/workspace/init    绑定工号 + clone/初始化 CodeHub 仓（mc-config init）
    POST /api/workspace/sync    pull --ff-only（mc-config sync）
    POST /api/workspace/push    只提交 users/<工号>/（mc-config push）

命令实现全部复用 ``moonperf/workspace.py``（CLI 与 WebUI 单一事实来源），
本模块只负责：参数解析、输出捕获、ConfigError -> 400、git 操作串行化。
"""
import contextlib
import io
import os
import threading

from moonperf import workspace as ws
from moonperf.config import ConfigError
from moonperf.core import paths as core_paths

from ..common import ApiError, read_json_body

ROUTES = []

# init/sync/push 都操作同一个 hub clone：并发调用会让 git index 互相踩踏。
_LOCK = threading.Lock()


def _bound_user():
    """当前绑定工号；未初始化返回 None，非法指针显式报错。"""
    try:
        return core_paths.workspace_user()
    except ValueError as exc:
        raise ApiError(400, str(exc))


def _users():
    """hub 里实际存在的用户家目录（排序、过滤非法目录名）。"""
    root = core_paths.hub_users_dir()
    try:
        names = sorted(os.listdir(root))
    except OSError:
        return []
    out = []
    for name in names:
        if name.startswith(".") or not os.path.isdir(os.path.join(root, name)):
            continue
        try:
            out.append(core_paths.normalize_user(name))
        except ValueError:
            continue
    return out


def _hub_status():
    hub = core_paths.hub_dir()
    out = {"path": hub, "is_repo": ws._repo(hub), "origin": None,
           "branch": None, "upstream": None, "ahead": 0, "behind": 0,
           "dirty": False}
    if not out["is_repo"]:
        return out
    out["origin"] = ws._origin(hub)
    out["branch"] = ws._git_ok(hub, "rev-parse", "--abbrev-ref", "HEAD").strip()
    out["upstream"] = ws._upstream(hub)
    ab = ws._ahead_behind(hub)
    if ab is not None:
        out["behind"], out["ahead"] = ab
    out["dirty"] = bool(ws._git_ok(
        hub, "status", "--porcelain", "--untracked-files=all").strip())
    return out


def _run(fn, args):
    """执行 mc-config 命令并捕获 stdout（失败转 400，保留已产生的输出）。"""
    buf = io.StringIO()
    try:
        with _LOCK, contextlib.redirect_stdout(buf):
            fn(args)
    except (ConfigError, ValueError) as exc:
        detail = buf.getvalue().strip()
        message = str(exc)
        if detail:
            message = detail + "\n" + message
        raise ApiError(400, message)
    except OSError as exc:
        raise ApiError(500, "workspace 操作失败: {}".format(exc))
    lines = [ln for ln in buf.getvalue().splitlines() if ln.strip()]
    return lines


def api_workspace_status(handler, query):
    bound = _bound_user()
    users = _users()
    if bound and bound not in users:
        users = sorted(users + [bound])
    return {"bound": bound, "users": users, "local": True,
            "hub": _hub_status()}


def api_workspace_init(handler, query):
    body = read_json_body(handler)
    raw = (body.get("user") or "").strip()
    if not raw:
        raise ApiError(400, "缺少工号")
    try:
        ident = core_paths.normalize_user(raw)
    except ValueError as exc:
        raise ApiError(400, str(exc))
    remote = (body.get("remote") or "").strip() or None
    args = type("Args", (), {"user": ident, "remote": remote})()
    lines = _run(ws.cmd_init, args)
    return {"ok": True, "user": ident, "output": lines}


def api_workspace_sync(handler, query):
    lines = _run(ws.cmd_sync, type("Args", (), {})())
    return {"ok": True, "output": lines}


def api_workspace_push(handler, query):
    body = read_json_body(handler)
    message = (body.get("message") or "").strip() or None
    lines = _run(ws.cmd_push, type("Args", (), {"message": message})())
    return {"ok": True, "output": lines}


ROUTES += [
    ("GET", r"^/api/workspace/status$", api_workspace_status),
    ("POST", r"^/api/workspace/init$", api_workspace_init),
    ("POST", r"^/api/workspace/sync$", api_workspace_sync),
    ("POST", r"^/api/workspace/push$", api_workspace_push),
]
