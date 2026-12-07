"""六层独立测试（L 系列）：A 配置 / B 编排 / C 运行 / D 收集 / E 报表 / F WebUI。

约定（见 .opencode/plan/2026-12-07-layer-tests-l-series.md）：
- 层测试只经 ``layers.<layer>.surface`` 引用被测接口；
- 层间只在夹具文件上单向依赖（``layers._shared`` 提供共享构造器）；
- 物理重构（A–F 拆包）时只改 surface 的 import 行与映射表测试，
  其余断言一律不动。
"""
