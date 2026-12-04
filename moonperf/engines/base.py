"""Engine identity + config channel isolation (Q17).

Engine is an explicit axis of a run (``python`` | ``kvtest``).  It is never
inferred from the scenario or from a config directory: either ``--engine``
selects it or the config pins ``"engine"`` (both given must agree).

Engine-specific configuration lives in ``engines.<engine>`` blocks.  Loading a
config with engine *E* merges ``engines.E`` into the top level and **never**
applies another engine's block (channel isolation).  A config that declares
engine blocks but has none for the selected engine is an explicit error — no
silent fallback to a default engine.

This module is dependency free (no benchmark import) so tests, the WebUI and
the orchestrator share one implementation.
"""

ENGINE_NAMES = ("python", "kvtest")


class EngineError(RuntimeError):
    """Explicit engine/config error (never downgraded to a warning)."""


def _deep_merge(dst, src):
    for key, value in (src or {}).items():
        if isinstance(value, dict) and isinstance(dst.get(key), dict):
            _deep_merge(dst[key], value)
        else:
            dst[key] = value
    return dst


def normalize_engine(value, source="engine"):
    """Return a valid engine name, ``None`` for absent, else raise."""
    if value in (None, ""):
        return None
    if value not in ENGINE_NAMES:
        raise EngineError("{}: unknown engine {!r} (choose {})".format(
            source, value, "/".join(ENGINE_NAMES)))
    return value


def resolve_engine(cli_engine, pinned_engine):
    """Effective engine from ``--engine`` and the config pin.

    - both present and different -> EngineError (the config is authoritative
      about its own engine; the selector must agree);
    - neither present -> EngineError (engine is required, no default);
    - otherwise the present one wins.
    """
    cli = normalize_engine(cli_engine, "--engine")
    pin = normalize_engine(pinned_engine, "config engine")
    if cli and pin and cli != pin:
        raise EngineError(
            "engine conflict: --engine {} but the config pins {}; remove one "
            "of them".format(cli, pin))
    chosen = cli or pin
    if not chosen:
        raise EngineError(
            "engine is required: pass --engine {python,kvtest} or pin "
            "\"engine\" in the config")
    return chosen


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
