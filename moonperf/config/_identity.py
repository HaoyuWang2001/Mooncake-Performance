"""身份模型（engine × scenario）的包内权威（零依赖叶子）。

``ConfigError`` 是 A 层唯一的公共错误类型；``EngineError`` / ``ScenarioError``
是包内细分（仍按 ``ConfigError`` 捕获）。``engines/base.py`` 与
``scenarios/base.py`` 直接使用本模块的名字。
"""

ENGINE_NAMES = ("python", "kvtest")
SCENARIO_NAMES = ("basic", "pipeline")


class ConfigError(RuntimeError):
    """A 层配置错误：CLI 组合、通道缺失、workload 身份/路径、片段直载。"""


class EngineError(ConfigError):
    """引擎轴错误（包内细分）。"""


class ScenarioError(ConfigError):
    """场景轴错误（包内细分）。"""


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
