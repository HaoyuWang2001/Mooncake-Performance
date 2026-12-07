"""A 层（配置解析）：argv → 冻结的 RunSpec。

**唯一公共入口**：``load_run_specs``；**唯一公共错误类型**：``ConfigError``。
其余模块（``_identity`` / ``_workload`` / ``_cli`` / ``_spec``）全部为包内
实现，不对外暴露。
"""
from moonperf.config._identity import ConfigError
from moonperf.config._spec import load_run_specs

__all__ = ["ConfigError", "load_run_specs"]
