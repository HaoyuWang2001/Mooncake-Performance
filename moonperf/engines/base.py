"""Engine identity + config channel isolation (Q17).

Engine is an explicit axis of a run (``python`` | ``kvtest``).  It is never
inferred from the scenario or from a config directory: either ``--engine``
selects it or the config pins ``"engine"`` (both given must agree).

身份权威已上移 A 层（``moonperf.config.identity``）；本模块保留 re-export，
既有导入者（benchmark/WebUI/tests）不受影响。``engines.<engine>`` 块机制
已退役（loader 直接拒绝该键），本模块仅保留 ``apply_engine_block`` 供旧的
引擎级测试使用。

This module is dependency free (no benchmark import) so tests, the WebUI and
the orchestrator share one implementation.
"""
from moonperf.config._identity import (  # noqa: F401
    ENGINE_NAMES, EngineError, normalize_engine, resolve_engine)


def _deep_merge(dst, src):
    for key, value in (src or {}).items():
        if isinstance(value, dict) and isinstance(dst.get(key), dict):
            _deep_merge(dst[key], value)
        else:
            dst[key] = value
    return dst


def apply_engine_block(cfg, engine):
    """Merge ``cfg["engines"][engine]`` into *cfg* and drop the block.

    Returns ``(cfg, ignored)`` where *ignored* is the sorted tuple of other
    engine blocks that were present but not applied.  Raises when the config
    declares engine blocks but not one for *engine* (explicit, no fallback).
    """
    engine = normalize_engine(engine)
    if not engine:
        raise EngineError("engine is required to apply engine config blocks")
    blocks = cfg.pop("engines", None)
    if blocks is None:
        return cfg, ()
    if not isinstance(blocks, dict):
        raise EngineError('"engines" must be an object keyed by engine name')
    unknown = sorted(k for k in blocks if k not in ENGINE_NAMES)
    if unknown:
        raise EngineError("unknown engine block(s): {} (choose {})".format(
            ", ".join(unknown), "/".join(ENGINE_NAMES)))
    if engine not in blocks:
        raise EngineError(
            'config declares engine block(s) {} but not "{}"; add '
            '"engines.{}" or run one of the declared engines'.format(
                ", ".join(sorted(blocks)) or "(none)", engine, engine))
    _deep_merge(cfg, blocks[engine])
    ignored = tuple(sorted(k for k in blocks if k != engine))
    return cfg, ignored
