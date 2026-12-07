"""A 层（配置解析）接口适配：层测试唯一 import 入口。

今日指向 ``benchmark.py`` 的 loader；物理重构（A–F 拆包）时只改本文件的
import，测试断言不动（映射由 ``layers/test_surface_map.py`` 锁定）。

被测语义：``configs/<engine>/<scenario>/`` 祖先链深合并、engine/scenario
钉死、路径身份一致性校验、``engines`` 键拒绝、废弃键 WARN+摘除。
"""
import benchmark

load_scenario_config = benchmark.load_scenario_config
collect_config_files = benchmark.collect_config_files
