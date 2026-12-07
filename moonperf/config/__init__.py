"""A 层（配置解析）：argv + 配置文件原始内容 → 唯一冻结的 RunSpec 契约。

物理布局：
- ``identity.py``  身份模型（engine × scenario）的权威（零依赖叶子）；
- ``workload.py``  祖先链深合并 / 身份钉死 / 路径一致性 / 配置收集；
- ``cli.py``       CLI 解析与入口校验（deploy 显式轴、通道缺省、路径收集）；
- ``spec.py``      RunSpec 组装（本层唯一公共产物）。

调用方只消费 ``load_run_specs()`` 的返回字典；运行期事件（STOP/时钟）与
下游执行结果不属于本层契约。
"""
from moonperf.config.identity import (  # noqa: F401
    ENGINE_NAMES, SCENARIO_NAMES, EngineError, ScenarioError)
from moonperf.config.workload import (  # noqa: F401
    CONFIGS_DIR, CONFIG_INHERIT_ROOT, collect_config_files,
    load_scenario_config)
from moonperf.config.cli import parse_arguments  # noqa: F401
from moonperf.config.spec import load_run_specs  # noqa: F401

__all__ = [
    "ENGINE_NAMES", "SCENARIO_NAMES", "EngineError", "ScenarioError",
    "CONFIGS_DIR", "CONFIG_INHERIT_ROOT", "collect_config_files",
    "load_scenario_config", "parse_arguments", "load_run_specs",
]
