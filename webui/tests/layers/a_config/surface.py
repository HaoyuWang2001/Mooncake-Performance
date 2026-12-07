"""A 层（配置解析）接口适配：层测试唯一 import 入口。

A 层只有一个公共入口 ``load_run_specs`` 和一个公共错误类型 ``ConfigError``。
"""
from moonperf.config import ConfigError, load_run_specs

__all__ = ["ConfigError", "load_run_specs"]
