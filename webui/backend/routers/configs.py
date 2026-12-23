#!/usr/bin/env python3
"""configs router：/api/configs、/api/config（读/写/校验）。

写入前校验复用编排器自身的 loader/validator（benchmark.data_size_list /
pipeline_plan / _configs.json 继承合并）；校验通过后**原子写回、不保留备份**。"""
import json
import os
import shutil
import subprocess
import tempfile

import benchmark as bm

from moonperf.config import _workload as _a_workload
from moonperf.core import paths as _core_paths
from moonperf.engines import base as _engine_base
from moonperf.engines.kvtest import plan as _kvtest_engine_plan
from moonperf.scenarios import base as _scenario_base

from .. import runmgr
from ..common import (ApiError, atomic_write, jpath, read_json_body,
                      real_under)
from ..paths import CONF_ROOTS, ROOT

ROUTES = []


def _deep_merge(base, overlay):
    """递归深合并（dict 键合、其它类型整体替换）。F 层本地实现。"""
    for key, value in overlay.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            _deep_merge(base[key], value)
        else:
            base[key] = value
    return base


# ------------------------------------------------------------- 校验（复用编排器）

def _pipeline_plan(cfg, node_count=1):
    return _scenario_base.plan("pipeline", cfg, node_count)


def _kvtest_plan(cfg, node_count=1):
    base_cfg = dict(cfg)
    base_cfg.pop("client", None)
    plan = _pipeline_plan(base_cfg, node_count)
    if cfg.get("scenario") == "basic":
        role = _scenario_base.get("basic").single_role(cfg)
        return _kvtest_engine_plan.single_role_plan(cfg, plan, role)
    return _kvtest_engine_plan.adapt_plan(cfg, plan, node_count)


def _basic_k8s_numa_node(cfg):
    node = cfg.get("k8s_numa_node")
    if node is None:
        return None
    if isinstance(node, bool) or not isinstance(node, int) or node < 0:
        raise RuntimeError("k8s_numa_node must be a non-negative integer")
    return node


def _walk_chain(root, parts):
    """[root, root/part1, root/part1/part2, ...]。"""
    levels = [root]
    acc = root
    for part in parts:
        acc = os.path.join(acc, part)
        levels.append(acc)
    return levels


def _inheritance_chain(path):
    """-> (category marker, [(level_dir, source)], parts)。

    只有 ``<engine>/...`` 场景路径有继承链；部署三件套等返回 (None, [], None)。
    用户命名空间只列用户链（source=user），不再混入框架 configs/ 链。
    根在调用时解析，与 ``moonperf.config._workload`` 完全一致（快照 override
    也不会在这里静默读活 hub）。
    """
    rp = os.path.realpath(path)
    kind, root, parts = _a_workload._namespace(os.path.dirname(rp))
    if kind is None or not parts or parts[0] not in _engine_base.ENGINE_NAMES:
        return None, [], None
    levels = []
    if kind == "user":
        levels.extend((d, "user") for d in _walk_chain(root, parts))
        cat = "users/" + os.path.basename(root)
    else:
        levels.extend((d, "framework") for d in _walk_chain(root, parts))
        cat = "configs"
    return cat, levels, parts


_ENV_PANEL_NAME = "env.mooncake.sh"
_REPO_ENV_PANEL = os.path.join(ROOT, "scripts", _ENV_PANEL_NAME)


def _is_env_panel(path):
    """允许读写的唯一非 .json 文件：仓库 scripts/env.mooncake.sh 与
    hub 用户家目录副本（workspace/hub/users/<工号>/env.mooncake.sh）。"""
    full = path if os.path.isabs(path) else os.path.join(ROOT, path)
    full = os.path.realpath(full)
    if full == os.path.realpath(_REPO_ENV_PANEL):
        return True
    users_dir = os.path.realpath(_core_paths.hub_users_dir())
    if not full.startswith(users_dir + os.sep):
        return False
    rel = os.path.relpath(full, users_dir).split(os.sep)
    return len(rel) == 2 and rel[1] == _ENV_PANEL_NAME


def validate_shell_content(content):
    """env.mooncake.sh 校验：非空 + `bash -n` 语法检查（无 bash 平台跳过）。"""
    if not (content or "").strip():
        return ["脚本内容为空"]
    bash = shutil.which("bash")
    if not bash:
        return []                     # Windows 等无 bash：无法语法检查
    fd, tmp = tempfile.mkstemp(prefix="env-validate-", suffix=".sh")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            f.write(content)
        proc = subprocess.run([bash, "-n", tmp],
                              capture_output=True, text=True)
        if proc.returncode != 0:
            lines = (proc.stderr or "").strip().splitlines()
            return ["bash -n: " + (lines[0] if lines else "syntax error")]
        return []
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def _atomic_write_keep_mode(path, content):
    """原子写回并保留原文件权限位（env.mooncake.sh 等脚本）。"""
    mode = None
    try:
        mode = os.stat(path).st_mode & 0o7777
    except OSError:
        pass
    atomic_write(path, content)
    if mode is not None:
        try:
            os.chmod(path, mode)
        except OSError:
            pass


def validate_config_content(path, content):
    """-> list of error strings (empty = valid). JSON 语法 + 语义校验。"""
    if os.path.basename(path) == _ENV_PANEL_NAME:
        return validate_shell_content(content)
    errors = []
    try:
        cfg = json.loads(content)
    except ValueError as exc:
        return ["JSON syntax error: {}".format(exc)]
    if not isinstance(cfg, dict):
        return ["top level must be a JSON object"]
    base = os.path.basename(path)
    if base.startswith("_"):
        # shared-defaults fragment: syntax is all we can check
        return errors
    cat, levels, parts = _inheritance_chain(path)
    if cat is None:
        return errors  # cluster/global/profile/external: syntax only
    merged = {}
    for level, _source in levels:
        frag = os.path.join(level, "_configs.json")
        if os.path.isfile(frag):
            try:
                _deep_merge(merged, json.load(open(frag, "r", encoding="utf-8")))
            except ValueError:
                pass
    _deep_merge(merged, cfg)
    engine = merged.get("engine")
    try:
        engine = _engine_base.resolve_engine(None, engine)
        if "engines" in merged:
            raise RuntimeError(
                "engines.<engine> is retired: put keys at the top level and "
                "use configs/<engine>/<scenario>/")
        scenario = merged.get("scenario")
        if scenario not in ("basic", "pipeline"):
            raise RuntimeError(
                "scenario must be basic|pipeline (got {!r})".format(scenario))
        if parts and parts[0] in _engine_base.ENGINE_NAMES and parts[0] != engine:
            raise RuntimeError(
                "config path pins engine={} but effective engine is {}".format(
                    parts[0], engine))
        if (len(parts) > 1 and parts[1] in ("basic", "pipeline")
                and parts[1] != scenario):
            raise RuntimeError(
                "config path pins scenario={} but effective scenario is {}"
                .format(parts[1], scenario))
        merged["engine"] = engine
    except RuntimeError as exc:
        errors.append(str(exc))
        engine, scenario = None, None
    try:
        _scenario_base.data_size_list(merged)
    except (RuntimeError, KeyError) as exc:
        errors.append(str(exc))
    if scenario == "basic":
        params = merged.get("params")
        if not isinstance(params, list) or not params:
            errors.append("params must be a non-empty array of "
                          "{num_clients, num_threads} objects")
        elif merged.get("operation") is not None:
            # operation 已声明时走场景层完整校验（params 矩阵/块守卫/角色）；
            # 仅改部分字段（未写 operation）时只做上面的 params 形状检查。
            try:
                _scenario_base.plan("basic", merged, 1)
            except (RuntimeError, KeyError, ValueError) as exc:
                errors.append(str(exc))
        try:
            _basic_k8s_numa_node(merged)
        except RuntimeError as exc:
            errors.append(str(exc))
    elif engine == "kvtest":
        try:
            _kvtest_plan(merged, 1)
        except (RuntimeError, KeyError, ValueError) as exc:
            errors.append("kvtest plan invalid: {}".format(exc))
    elif engine == "python":
        try:
            _pipeline_plan(merged, 1)
        except (RuntimeError, KeyError, ValueError) as exc:
            errors.append("pipeline plan invalid: {}".format(exc))
    if merged.get("protocol") not in (None, "tcp", "rdma", "ub"):
        errors.append("protocol must be one of tcp/rdma/ub")
    return errors


def validate_plan_content(content):
    """-> list of error strings, using run_schedule's own loaders."""
    errors = []
    fd, tmp = tempfile.mkstemp(prefix="plan-validate-", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
        rs = runmgr.load_run_schedule()
        try:
            plan = rs.load_plan(tmp)
        except SystemExit as exc:
            return [str(exc)]
        except ValueError as exc:      # 坏 JSON：显式 422，不落 500
            return ["invalid plan JSON: {}".format(exc)]
        if plan["tasks"] and rs.parse_trigger(plan["tasks"][0], 1) is None:
            errors.append("the FIRST task must carry date+time")
        if plan["on_fail"] not in ("continue", "abort"):
            errors.append("on_fail must be continue|abort")
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass
    return errors


# ---------------------------------------------------------------- API 实现

def _config_tree(base_dir, rel_prefix):
    """Recursive config tree node: {name, path, dirs[], files[]}.
    '_'-prefixed fragments are excluded (inheritance fragments, not
    runnable); demo/ is a plain directory like any other."""
    node = {"name": rel_prefix.rstrip("/").split("/")[-1],
            "path": rel_prefix, "dirs": [], "files": []}
    try:
        entries = sorted(os.listdir(base_dir))
    except OSError:
        return node
    for f in entries:
        fp = os.path.join(base_dir, f)
        if os.path.isdir(fp):
            if f.startswith(".") or f == "__pycache__":
                continue
            node["dirs"].append(_config_tree(fp, rel_prefix + f + "/"))
        elif f.endswith(".json") and not f.startswith("_"):
            node["files"].append(rel_prefix + f)
    return node


def _tree_count(node):
    return len(node["files"]) + sum(_tree_count(d) for d in node["dirs"])


def _collect_fragments(base_dir, rel_prefix):
    """分类树内全部 `_configs.json` 相对路径（继承碎片）。

    碎片不进 `_config_tree` 的 `files`——运行框选择树与 `config_count` 只
    关心可运行配置；配置维护页单独用 `fragments` 展示/打开它们。
    """
    out = []
    try:
        entries = sorted(os.listdir(base_dir))
    except OSError:
        return out
    for f in entries:
        fp = os.path.join(base_dir, f)
        if os.path.isdir(fp):
            if f.startswith(".") or f == "__pycache__":
                continue
            out.extend(_collect_fragments(fp, rel_prefix + f + "/"))
        elif f == "_configs.json":
            out.append(rel_prefix + f)
    return out


def _bound_user():
    """当前绑定工号；未初始化 / 工号非法 -> None。"""
    try:
        return _core_paths.workspace_user()
    except ValueError:
        return None


def _user_home(ident=None):
    """hub 用户家目录。

    ident 缺省 = 当前绑定工号（未启用 workspace / 工号非法 -> None）；
    显式 ident 只拼路径，不要求当前机器已绑定该工号。
    """
    if ident is not None:
        return os.path.join(_core_paths.hub_users_dir(), ident)
    try:
        return _core_paths.user_config_home()
    except ValueError:
        return None


def _selected_view_user(query):
    """`?user=` 显式视图：None=兼容旧行为；local=仅框架；<工号>=仅该用户。"""
    raw = (query.get("user", [None])[0] if query else None)
    if raw is None:
        return None
    raw = str(raw).strip()
    if not raw:
        return None
    if raw == "local":
        return "local"
    try:
        ident = _core_paths.normalize_user(raw)
    except ValueError as exc:
        raise ApiError(400, str(exc))
    if not os.path.isdir(os.path.join(_core_paths.hub_users_dir(), ident)):
        raise ApiError(404, "用户不存在：{}".format(ident))
    return ident


def _path_scope(path):
    """(kind, ident)：用户命名空间 -> ("user", 工号)；框架 configs -> ("framework", None)。"""
    full = path if os.path.isabs(path) else os.path.join(ROOT, path)
    full = os.path.realpath(full)
    users_root = os.path.realpath(_core_paths.hub_users_dir())
    if full.startswith(users_root + os.sep):
        rel = os.path.relpath(full, users_root)
        return "user", rel.split(os.sep)[0]
    configs_root = os.path.realpath(_core_paths.CONFIGS_DIR)
    if full == configs_root or full.startswith(configs_root + os.sep):
        return "framework", None
    return None, None


def _write_denied(path):
    """写权限从路径推导：users/<别人>/ -> 403；自己/框架/其它白名单后缀旧。"""
    kind, ident = _path_scope(path)
    if kind != "user":
        return None
    me = _bound_user()
    if me is not None and me == ident:
        return None
    hint = "（当前工号 {}）".format(me) if me else "（workspace 未初始化）"
    return ("只读：users/{}/ 不属于当前工号{}；切换用户或运行 "
            "`mc-config push`".format(ident, hint))


def _repo_ref(path):
    return os.path.relpath(path, ROOT).replace("\\", "/")


def api_configs(handler, query=None):
    """Config inventory（支持 `?user=local|<工号>` 排他视图）。

    `general` = every deployment json (configs root + _ssh/ + _k8s/ dirs)
    except *.example.json templates; `categories` = a config tree for EVERY
    non-underscore subdirectory of configs/。显式 `user` 时只列该视图：
    local -> 仅框架 configs/；<工号> -> 仅该用户 hub 家目录（自己/别人一样）。
    不带参数保持旧行为（框架 + 当前绑定用户），供 CLI/旧客户端兼容。
    """
    view_user = _selected_view_user(query)
    if view_user is None:
        # 未显式选择：workspace 已绑定工号时只读该用户命名空间，否则 local
        view_user = _bound_user() or "local"
    out = {"general": [], "general_items": [], "env": None,
           "global_fragments": [],
           "categories": {}, "cluster_candidates": [],
           "global_candidates": [], "profile_candidates": [],
           "view": {"user": view_user, "writable": True}}
    show_framework = view_user == "local"
    home = None if view_user == "local" else _user_home(view_user)
    # 通用配置「新建」落点目录（按当前视图：框架 configs/ 或用户 hub 家目录）
    general_dirs = {}
    if show_framework:
        general_dirs["_ssh"] = "configs/_ssh/"
        general_dirs["_k8s"] = "configs/_k8s/"
    if home and os.path.isdir(home):
        base = _repo_ref(home).rstrip("/")
        general_dirs["_ssh"] = base + "/_ssh/"
        general_dirs["_k8s"] = base + "/_k8s/"
    out["general_dirs"] = general_dirs
    if show_framework and os.path.isdir(_core_paths.CONFIGS_DIR):
        general_dirs = ["", "_ssh", "_k8s"]
        for sub in general_dirs:
            dpath = os.path.join(_core_paths.CONFIGS_DIR, sub)
            if not os.path.isdir(dpath):
                continue
            prefix = ("configs/" + sub) if sub else "configs"
            for f in sorted(os.listdir(dpath)):
                fp = os.path.join(dpath, f)
                if os.path.isfile(fp) and f.endswith(".json") \
                        and not f.endswith(".example.json"):
                    out["general"].append(prefix.rstrip("/") + "/" + f)
        for name in sorted(os.listdir(_core_paths.CONFIGS_DIR)):
            dpath = os.path.join(_core_paths.CONFIGS_DIR, name)
            if not os.path.isdir(dpath) or name.startswith("_") \
                    or name.startswith("."):
                continue
            tree = _config_tree(dpath, "configs/" + name + "/")
            out["categories"][name] = {
                "tree": tree, "config_count": _tree_count(tree),
                "fragments": _collect_fragments(dpath,
                                                "configs/" + name + "/")}
        gfrac = os.path.join(_core_paths.CONFIGS_DIR, "_configs.json")
        if os.path.isfile(gfrac):
            out["global_fragments"].append(_repo_ref(gfrac))
    # 多用户 workspace：hub 用户家目录里的部署三件套与场景配置（按视图排他）
    if home and os.path.isdir(home):
        ident = os.path.basename(home)
        for sub in ("_ssh", "_k8s"):
            dpath = os.path.join(home, sub)
            if not os.path.isdir(dpath):
                continue
            for f in sorted(os.listdir(dpath)):
                fp = os.path.join(dpath, f)
                if os.path.isfile(fp) and f.endswith(".json") \
                        and not f.endswith(".example.json"):
                    out["general"].append(_repo_ref(fp))
        for name in sorted(os.listdir(home)):
            dpath = os.path.join(home, name)
            if not os.path.isdir(dpath) or name.startswith("_") \
                    or name.startswith("."):
                continue
            prefix = _repo_ref(dpath).rstrip("/") + "/"
            tree = _config_tree(dpath, prefix)
            out["categories"]["users/" + ident + "/" + name] = {
                "tree": tree, "config_count": _tree_count(tree),
                "fragments": _collect_fragments(dpath, prefix)}
        ufrac = os.path.join(home, "_configs.json")
        if os.path.isfile(ufrac):
            out["global_fragments"].append(_repo_ref(ufrac))
    if view_user != "local":
        out["view"]["writable"] = _bound_user() == view_user
    # 当前视图的 env.mooncake.sh（local/缺省 = 仓库 scripts/；工号 = 该用户家目录）
    if view_user != "local":
        env_abs = os.path.join(_core_paths.hub_users_dir(), view_user,
                               _ENV_PANEL_NAME)
    else:
        env_abs = _REPO_ENV_PANEL
    out["env"] = {"path": _repo_ref(env_abs),
                  "exists": os.path.isfile(env_abs)}
    for p in out["general"]:
        base = os.path.basename(p)
        # tag the owning mode dir (_ssh / _k8s / root) so the run box can
        # filter candidates by mode
        if "/_ssh/" in p:
            owner = "_ssh"
        elif "/_k8s/" in p:
            owner = "_k8s"
        else:
            owner = "root"
        out["general_items"].append({"path": p, "owner": owner})
        tagged = {"path": p, "owner": owner}
        if base.startswith("cluster"):
            out["cluster_candidates"].append(tagged)
        elif base.startswith("global"):
            out["global_candidates"].append(tagged)
        elif base.startswith("profile"):
            out["profile_candidates"].append(tagged)
    return out


def api_config_chain(handler, query):
    """GET /api/config/chain?path=...

    返回该配置的完整继承链（场景根 -> 文件所在目录各级 `_configs.json`，
    缺失级也列出）+ 文件自身 + 合并后的生效配置。供配置维护弹窗一次性展示。
    """
    path = jpath(query, "path")
    full = os.path.join(ROOT, path)
    if not (real_under(full, CONF_ROOTS) or _is_env_panel(path)):
        raise ApiError(404, "config not found: {}".format(path))
    if not os.path.isfile(full):
        if _is_env_panel(path):
            # 用户视图里尚未创建的 env.mooncake.sh：允许以空草稿打开并保存创建
            return {"path": path, "inherits": False, "category": "",
                    "levels": [{"kind": "self", "path": path,
                                "exists": False, "content": "", "bytes": 0}],
                    "effective": "", "error": ""}
        raise ApiError(404, "config not found: {}".format(path))
    cat, chain, _parts = _inheritance_chain(full)
    levels = []
    merged = {}
    for d, source in chain:
        frag = os.path.join(d, "_configs.json")
        rel = os.path.relpath(frag, ROOT).replace("\\", "/")
        item = {"kind": "defaults", "path": rel, "exists": False,
                "content": "", "bytes": 0, "source": source}
        if os.path.isfile(frag):
            try:
                with open(frag, "r", encoding="utf-8") as f:
                    content = f.read()
                doc = json.loads(content)
            except (OSError, ValueError) as exc:
                item.update({"exists": True,
                             "error": "解析失败: {}".format(exc)})
                levels.append(item)
                continue
            item.update({"exists": True, "content": content,
                         "bytes": len(content.encode("utf-8"))})
            if isinstance(doc, dict):
                _deep_merge(merged, doc)
        levels.append(item)
    try:
        with open(full, "r", encoding="utf-8", errors="replace") as f:
            self_content = f.read()
    except OSError as exc:
        raise ApiError(500, "read config failed: {}".format(exc))
    levels.append({"kind": "self", "path": path, "exists": True,
                   "content": self_content,
                   "bytes": len(self_content.encode("utf-8"))})
    effective = ""
    error = ""
    if cat is not None:
        if os.path.basename(full).startswith("_"):
            # 继承碎片不是可运行配置：只展示已合并的片段内容
            try:
                doc = json.loads(self_content)
                if isinstance(doc, dict):
                    _deep_merge(merged, doc)
            except ValueError:
                pass
            if merged:
                effective = json.dumps(merged, ensure_ascii=False, indent=2)
        else:
            # 生效配置统一交给 _workload（含 extends 基线），预览与运行一致
            try:
                doc = _a_workload._resolve(full, [])
                effective = json.dumps(doc, ensure_ascii=False, indent=2)
            except Exception as exc:      # 文件可能刚被改坏，显式回传错误
                error = str(exc)
    return {"path": path, "inherits": cat is not None,
            "category": cat or "", "levels": levels,
            "effective": effective, "error": error}


def api_config_get(handler, query):
    path = jpath(query, "path")
    full = os.path.join(ROOT, path)
    if not (real_under(full, CONF_ROOTS) or _is_env_panel(path)) \
            or not os.path.isfile(full):
        raise ApiError(404, "config not found (allowed roots: configs/, schedule/, workspace/hub/users/, scripts/env.mooncake.sh): {}".format(path))
    with open(full, "r", encoding="utf-8", errors="replace") as f:
        return {"path": path, "content": f.read()}


def api_config_put(handler, query):
    body = read_json_body(handler)
    path = body.get("path", "")
    content = body.get("content", "")
    full = os.path.join(ROOT, path)
    if not (real_under(full, CONF_ROOTS) or _is_env_panel(path)):
        raise ApiError(400, "path outside allowed roots (configs/, schedule/, workspace/hub/users/, scripts/env.mooncake.sh): {}".format(path))
    denied = _write_denied(path)
    if denied:
        raise ApiError(403, denied)
    if _is_env_panel(path):
        errors = validate_shell_content(content)
        if errors:
            raise ApiError(422, "; ".join(errors))
        _atomic_write_keep_mode(full, content)
        return {"ok": True, "path": path}
    if not path.endswith(".json"):
        raise ApiError(400, "only .json files are editable")
    errors = validate_config_content(full, content)
    if errors:
        raise ApiError(422, "; ".join(errors))
    atomic_write(full, content)
    return {"ok": True, "path": path}


def api_config_validate(handler, query):
    body = read_json_body(handler)
    path = body.get("path", "")
    full = os.path.join(ROOT, path)
    if not (real_under(full, CONF_ROOTS) or _is_env_panel(path)):
        raise ApiError(400, "path outside allowed roots: {}".format(path))
    denied = _write_denied(path)
    if denied:
        raise ApiError(403, denied)
    return {"ok_path": os.path.isfile(full),
            "errors": validate_config_content(full, body.get("content", ""))}


ROUTES += [
    ("GET", r"^/api/configs$", lambda h, q, m=None: api_configs(h, q)),
    ("GET", r"^/api/config/chain$", api_config_chain),
    ("GET", r"^/api/config$", api_config_get),
    ("PUT", r"^/api/config$", lambda h, q, m=None: api_config_put(h, q)),
    ("POST", r"^/api/config/validate$", lambda h, q, m=None: api_config_validate(h, q)),
]
