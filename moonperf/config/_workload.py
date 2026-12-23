"""包内实现 · workload 配置：祖先链合并、身份钉死、路径一致性、配置收集。

布局 ``configs/<engine>/<scenario>/``：引擎/场景由目录钉死；任意层级允许
``_configs.json`` 片段（根 → 引擎 → 场景 → 更深），从外到内深合并；
配置文件最后合并、永远赢。外部路径（两个继承根之外）不做继承、不做路径校验。

继承根在**调用时**解析（全部是显式切换，不做跨根静默回落）：

- ``MC_CONFIGS_INHERIT_ROOT``（实例快照运行）优先：该目录是框架继承根；
- ``MC_CONFIGS_USERS_ROOT``：用户命名空间根。未设置且 ``MC_CONFIGS_INHERIT_ROOT``
  也未设置时用活 hub（``workspace/hub/users``）；只设置框架根时用户链禁用，
  ``@工号/`` 引用直接报错（快照不得读取实时 hub）；
- **双根**：框架 ``configs/`` 链仅用于 local 配置；用户命名空间只叠用户自己的链
  ``workspace/hub/users/<工号>/<engine>/<scenario>/`` 同级链；
- ``extends``：场景文件可声明一个或多个被派生配置（相对本文件目录，或
  ``@工号/<路径>``），基线合并完成后由派生文件覆盖；递归解析、环检测、限深
  （``_EXTENDS_MAX_DEPTH``）。

用户命名空间必须镜像 ``<engine>/<scenario>/``，与框架目录钉死同语义。
"""
import os

from moonperf.config import _identity
from moonperf.core import paths as _core_paths
from utils import load_json, log, parse_duration_seconds

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
CONFIGS_DIR = os.path.join(ROOT, "configs")

_EXTENDS_MAX_DEPTH = 16


def framework_root():
    """框架继承根：快照 override 优先，否则仓库 ``configs/``。"""
    override = os.environ.get("MC_CONFIGS_INHERIT_ROOT")
    return os.path.normpath(override) if override else CONFIGS_DIR


def users_root():
    """用户命名空间根；``None`` = 用户链禁用（只设了框架 override）。"""
    override = os.environ.get("MC_CONFIGS_USERS_ROOT")
    if override:
        return os.path.normpath(override)
    if os.environ.get("MC_CONFIGS_INHERIT_ROOT"):
        return None
    return os.path.normpath(_core_paths.hub_users_dir())


def expand_user_ref(value):
    """``@工号/<路径>`` → 当前用户根内绝对路径；其它值原样返回。

    工号只做文件名安全校验；越界（``..``）显式拒绝。用户链被快照禁用时
    直接报错（不读活 hub）。共享根不存在时仍然返回目标路径，由调用方按
    “文件不存在”报错（提示 ``mc-config sync``）。
    """
    if not value.startswith("@"):
        return value
    text = value.replace("\\", "/")
    ident, sep, rel = text[1:].partition("/")
    if not ident or not sep or not rel.strip("/"):
        raise _identity.ConfigError(
            "用户引用必须是 @工号/<路径>：{!r}".format(value))
    try:
        ident = _core_paths.normalize_user(ident)
    except ValueError as exc:
        raise _identity.ConfigError(str(exc))
    root = users_root()
    if root is None:
        raise _identity.ConfigError(
            "用户链已禁用（实例快照只读冻结配置），不能用用户引用：{!r}"
            .format(value))
    root = os.path.normpath(os.path.join(root, ident))
    target = os.path.normpath(os.path.join(root, *rel.split("/")))
    if target != root and not target.startswith(root + os.sep):
        raise _identity.ConfigError("用户引用越界：{!r}".format(value))
    return target


def _rel_parts(path, root):
    if path == root:
        return []
    if path.startswith(root + os.sep):
        return os.path.relpath(path, root).split(os.sep)
    return None


def _namespace(cfg_dir):
    """(kind, namespace_root, parts)；两个继承根之外返回 (None, None, None)。

    kind ∈ {"framework", "user"}；parts 相对该命名空间根（用户根不含工号
    层；框架命名空间只服务 local，用户命名空间只叠自己的链）。
    """
    cfg_dir = os.path.normpath(cfg_dir)
    users = users_root()
    if users:
        rel = _rel_parts(cfg_dir, users)
        if rel:
            try:
                ident = _core_paths.normalize_user(rel[0])
            except ValueError:
                return None, None, None
            return "user", os.path.join(users, ident), rel[1:]
    root = framework_root()
    parts = _rel_parts(cfg_dir, root)
    if parts is not None:
        return "framework", root, parts
    return None, None, None


def _apply_chain(merged, root, parts):
    levels = [root]
    acc = root
    for part in parts:
        acc = os.path.join(acc, part)
        levels.append(acc)
    for level in levels:
        frag = os.path.join(level, "_configs.json")
        if os.path.isfile(frag):
            _deep_merge(merged, load_json(frag))


def _extends_refs(value, cfg_path):
    if value is None:
        return []
    if isinstance(value, str):
        refs = [value]
    elif isinstance(value, list):
        refs = value
    else:
        raise _identity.ConfigError(
            "extends 必须是字符串或字符串列表：{}".format(cfg_path))
    out = []
    for ref in refs:
        if not isinstance(ref, str) or not ref.strip():
            raise _identity.ConfigError(
                "extends 条目必须是非空字符串：{}".format(cfg_path))
        out.append(ref.strip())
    return out


def _resolve_ref(ref, base_dir):
    if ref.startswith("@"):
        return expand_user_ref(ref)
    if os.path.isabs(ref):
        return ref
    return os.path.join(base_dir, ref)


def _resolve(cfg_path, stack):
    """合并单文件的继承链与 extends；身份校验留给 ``_load``。"""
    cfg_path = os.path.abspath(cfg_path)
    if not os.path.isfile(cfg_path):
        raise _identity.ConfigError("config not found: {}".format(cfg_path))
    real = os.path.realpath(cfg_path)
    if real in stack:
        cycle = stack[stack.index(real):] + [real]
        raise _identity.ConfigError(
            "extends 循环引用：\n" + " -> ".join(cycle))
    if len(stack) >= _EXTENDS_MAX_DEPTH:
        raise _identity.ConfigError(
            "extends 层级超过 {}：{}".format(_EXTENDS_MAX_DEPTH, cfg_path))
    if os.path.basename(cfg_path).startswith("_"):
        raise _identity.ConfigError(
            "{} is a shared-defaults fragment, not a runnable scenario".format(
                cfg_path))
    cfg = load_json(cfg_path)
    if not isinstance(cfg, dict):
        raise _identity.ConfigError(
            "config must be a JSON object: {}".format(cfg_path))
    cfg_dir = os.path.normpath(os.path.dirname(cfg_path))
    kind, root, parts = _namespace(cfg_dir)
    if kind == "user":
        if (not parts or parts[0] not in _identity.ENGINE_NAMES
                or len(parts) < 2
                or parts[1] not in _identity.SCENARIO_NAMES):
            raise _identity.ConfigError(
                "用户场景必须镜像 <engine>/<scenario>/ 布局：{}".format(
                    cfg_path))
    parts = parts or []
    merged = {}
    if kind == "user":
        # 用户命名空间只叠用户自己的同层链（workspace 下不读取仓库 configs/）
        _apply_chain(merged, root, parts)
    elif kind == "framework":
        _apply_chain(merged, root, parts)
    hint_engine = (parts[0] if parts and parts[0] in _identity.ENGINE_NAMES
                   else None)
    hint_scenario = (parts[1] if len(parts) > 1
                     and parts[1] in _identity.SCENARIO_NAMES else None)
    for ref in _extends_refs(cfg.get("extends"), cfg_path):
        base_path = _resolve_ref(ref, cfg_dir)
        if kind == "user" and _core_paths.is_under_configs(base_path):
            raise _identity.ConfigError(
                "workspace 配置禁止引用仓库 configs/：{}（来自 {}）".format(
                    ref, cfg_path))
        base = _resolve(base_path, stack + [real])
        for key, want in (("engine", hint_engine),
                          ("scenario", hint_scenario)):
            got = base.get(key)
            if want and got and got != want:
                raise _identity.ConfigError(
                    "extends 基线包含 {}={!r}，与当前配置钉死的 {!r} 冲突："
                    "{}".format(key, got, want, ref))
            base.pop(key, None)
        base.pop("extends", None)
        _deep_merge(merged, base)
    cfg.pop("extends", None)
    _deep_merge(merged, cfg)
    return merged


def _deep_merge(base, overlay):
    """Recursively merge overlay into base: dict values merge key-by-key (so
    a child _configs.json can extend a parent's writer/reader skeleton
    without repeating every field), any other type replaces outright."""
    for k, v in overlay.items():
        if isinstance(v, dict) and isinstance(base.get(k), dict):
            _deep_merge(base[k], v)
        else:
            base[k] = v
    return base


def _load(cfg_path, engine=None):
    """Load a scenario config with layered _configs.json inheritance.

    Identity: ``scenario`` ∈ {basic, pipeline}; ``engine`` ∈ {python, kvtest}
    is resolved from ``--engine`` (the *engine* argument) or the config pin
    and must agree.  Layout is ``<engine>/<scenario>/``; every
    ``_configs.json`` on the ancestor chain is deep-merged, outermost first.
    Files under the repo ``configs/`` use that single chain; files under
    ``workspace/hub/users/<工号>/`` use only the user namespace chain (the
    repository ``configs/`` tree is never read in workspace mode).  The
    path's engine and scenario directories must match the effective identity.
    Each level supplements/overrides the level above (dicts deep-merge,
    other values replace); ``extends`` baselines merge before the file body;
    the config file itself is merged last and always wins.  External config
    paths (outside both roots) get no inheritance.  The fragments themselves
    are not runnable scenarios and are rejected if passed directly."""
    cfg_dir = os.path.normpath(os.path.dirname(os.path.abspath(cfg_path)))
    kind, _root, parts = _namespace(cfg_dir)
    merged = _resolve(cfg_path, [])
    if "engines" in merged:
        raise _identity.ConfigError(
            "engines.<engine> is retired: put keys at the top level and use "
            "configs/<engine>/<scenario>/ (config {})".format(cfg_path))
    _engine = _identity.resolve_engine(engine, merged.get("engine"))
    _scenario = merged.get("scenario")
    if _scenario not in _identity.SCENARIO_NAMES:
        raise _identity.ConfigError(
            "scenario must be basic|pipeline (config {}): got {!r}".format(
                cfg_path, _scenario))
    if kind is not None:
        if parts and parts[0] in _identity.ENGINE_NAMES:
            if parts[0] != _engine:
                raise _identity.ConfigError(
                    "config path pins engine={} but the effective engine is "
                    "{}: {}".format(parts[0], _engine, cfg_path))
            if (len(parts) > 1 and parts[1] in _identity.SCENARIO_NAMES
                    and parts[1] != _scenario):
                raise _identity.ConfigError(
                    "config path pins scenario={} but the effective scenario "
                    "is {}: {}".format(parts[1], _scenario, cfg_path))
    merged["engine"] = _engine
    merged["scenario"] = _scenario
    # pipeline roles are cluster-oriented now (count_per_node x N on every
    # cluster node); the legacy per-role node lists are ignored with a WARN
    for role in ("writer", "reader"):
        blk = merged.get(role)
        if isinstance(blk, dict) and "client_nodes" in blk:
            log("[WARN] pipeline {}.client_nodes is deprecated and ignored "
                "(cluster-oriented: count_per_node x N on every cluster node); "
                "remove the field from the config".format(role))
            blk.pop("client_nodes", None)
    # pipeline has no key_count: the writable key space is derived from the
    # store capacity; a leftover field is ignored (basic keeps key_count)
    if merged.get("scenario") == "pipeline" and "key_count" in merged:
        log("[WARN] pipeline key_count is removed and ignored — the write "
            "key space is derived from the store capacity "
            "(store_total_size / master metrics); remove the field")
        merged.pop("key_count", None)
    _normalize_durations(merged, cfg_path)
    return merged


def _normalize_durations(cfg, cfg_path):
    """Normalize ``duration`` / ``warmup.duration`` to seconds (int/float).

    Strings like ``30s`` / ``10min`` / ``1.5h`` are accepted; numbers stay
    untouched. Normalizing here (right after the inheritance merge) means
    every downstream consumer keeps reading plain seconds.
    """
    def _one(raw):
        try:
            return parse_duration_seconds(raw)
        except (RuntimeError, ValueError, TypeError) as exc:
            raise _identity.ConfigError(
                "{} (config {})".format(exc, cfg_path))

    if cfg.get("duration") is not None:
        cfg["duration"] = _one(cfg["duration"])
    warmup = cfg.get("warmup")
    if isinstance(warmup, dict) and warmup.get("duration") is not None:
        warmup["duration"] = _one(warmup["duration"])


def _collect(directory):
    """Collect scenario config files under directory, RECURSIVELY (demo/ is a
    plain directory and is included like any other; "_"-prefixed files are
    skipped at every level — they are shared-defaults inheritance fragments,
    not runnable scenarios)."""
    found = []
    for root, dirs, files in os.walk(directory):
        # "_"-prefixed directories are deployment/tuning config dirs
        # (_ssh/_k8s/_spdiag_trees), never scenario collections
        dirs[:] = sorted(d for d in dirs if not d.startswith("_"))
        for f in sorted(files):
            if f.endswith(".json") and not f.startswith("_"):
                found.append(os.path.join(root, f))
    return found
