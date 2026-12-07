"""身份模型（engine × scenario）的唯一权威（A 层叶子，零依赖）。

engine / scenario 都是显式轴：由 ``--engine``、配置钉死或路径解析得出，
永不推断；缺失/冲突/未知一律显式报错（绝不静默回退）。

``engines/base.py`` 与 ``scenarios/base.py`` 保留 re-export，既有导入者
不受影响。
"""

ENGINE_NAMES = ("python", "kvtest")
SCENARIO_NAMES = ("basic", "pipeline")


class EngineError(RuntimeError):
    """Explicit engine/config error (never downgraded to a warning)."""


class ScenarioError(RuntimeError):
    """Explicit scenario identity error."""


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
