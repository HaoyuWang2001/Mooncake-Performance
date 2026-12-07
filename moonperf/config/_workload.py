"""包内实现 · workload 配置：祖先链合并、身份钉死、路径一致性、配置收集。

布局 ``configs/<engine>/<scenario>/``：引擎/场景由目录钉死；任意层级允许
``_configs.json`` 片段（configs/ 根 → 引擎 → 场景 → 更深），从外到内深合并；
配置文件最后合并、永远赢。外部路径（configs/ 之外）不做继承、不做路径校验。

继承根在**调用时**解析：``MC_CONFIGS_INHERIT_ROOT``（实例快照运行）优先，
否则仓库 ``configs/``。
"""
import os

from moonperf.config import _identity
from utils import load_json, log

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
CONFIGS_DIR = os.path.join(ROOT, "configs")


def _inherit_root():
    return os.environ.get("MC_CONFIGS_INHERIT_ROOT") or CONFIGS_DIR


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
    and must agree.  Layout is ``configs/<engine>/<scenario>/``; every
    ``_configs.json`` on the ancestor chain (from ``configs/`` down to the
    file's own directory) is deep-merged, outermost first.  The path's engine
    and scenario directories must match the effective identity.
    Each level supplements/overrides the level above (dicts deep-merge,
    other values replace); the config file is merged last and always wins.
    External config paths (outside configs/) get no inheritance. The
    fragments themselves are not runnable scenarios and are rejected if
    passed directly."""
    cfg = load_json(cfg_path)
    if os.path.basename(cfg_path).startswith("_"):
        raise _identity.ConfigError(
            "{} is a shared-defaults fragment, not a runnable scenario".format(
                cfg_path))
    cfg_dir = os.path.normpath(os.path.dirname(os.path.abspath(cfg_path)))
    root = os.path.normpath(_inherit_root())
    merged = {}
    under_root = (cfg_dir == root or cfg_dir.startswith(root + os.sep))
    if under_root:
        # generic ancestor chain: configs/ -> <engine>/ -> <scenario>/ -> ...
        chain = [root]
        rel_dir = os.path.relpath(cfg_dir, root)
        if rel_dir != ".":
            acc = root
            for part in rel_dir.split(os.sep):
                acc = os.path.join(acc, part)
                chain.append(acc)
        for level in chain:
            frag = os.path.join(level, "_configs.json")
            if os.path.isfile(frag):
                _deep_merge(merged, load_json(frag))
    _deep_merge(merged, cfg)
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
    if under_root:
        parts = os.path.relpath(cfg_dir, root).split(os.sep)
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
    return merged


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
