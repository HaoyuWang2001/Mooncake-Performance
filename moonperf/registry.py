"""唯一格注册表：engine × scenario × deploy = 8 格，能力显式（Q1/Q8）。

- 8 格必须全部声明；不可用的格标 ``supported=False`` 并写明原因（运行前显式拒绝，
  不得静默退化到别的格）；
- 本模块保持零依赖，可被测试 / 编排器 / 文档共同消费；
- P6 补齐 kvtest×basic 后，把 ``_UNSUPPORTED`` 清空即可。
"""

ENGINES = ("python", "kvtest")
SCENARIOS = ("basic", "pipeline")
DEPLOYS = ("k8s", "ssh")

# P6 之前 kvtest×basic 没有 runner（Q16）。
_UNSUPPORTED = {
    ("kvtest", "basic", "k8s"): "kvtest basic runner 尚未实现（Q16：P6 补齐）",
    ("kvtest", "basic", "ssh"): "kvtest basic runner 尚未实现（Q16：P6 补齐）",
}


def _cell(engine, scenario, deploy):
    reason = _UNSUPPORTED.get((engine, scenario, deploy), "")
    return {
        "engine": engine,
        "scenario": scenario,
        "deploy": deploy,
        "supported": not reason,
        "reason": reason,
    }


CELLS = {
    (engine, scenario, deploy): _cell(engine, scenario, deploy)
    for engine in ENGINES
    for scenario in SCENARIOS
    for deploy in DEPLOYS
}

CELL_ORDER = tuple(CELLS)


def get(engine, scenario, deploy):
    """取格声明；未知组合 -> KeyError（配置显式，不静默回退）。"""
    return CELLS[(engine, scenario, deploy)]


def supported_cells():
    return [key for key, spec in CELLS.items() if spec["supported"]]


def unsupported_cells():
    return [key for key, spec in CELLS.items() if not spec["supported"]]
