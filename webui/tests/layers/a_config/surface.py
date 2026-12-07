"""A 层（配置解析）接口适配：层测试唯一 import 入口。

今日指向 ``moonperf/config/``（L1 重构后）；物理位置再变化时只改本文件的
import，测试断言不动（映射由 ``layers/test_surface_map.py`` 锁定）。
"""
from moonperf.config import (
    CONFIGS_DIR, collect_config_files, load_run_specs,
    load_scenario_config, parse_arguments)

__all__ = ["CONFIGS_DIR", "collect_config_files", "load_run_specs",
           "load_scenario_config", "parse_arguments"]
