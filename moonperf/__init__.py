"""Mooncake-Performance 编排机侧核心包（解耦重构 P1+）。

目录 = 维度（Q1/Q4）：

  core/        与引擎/场景/部署无关的流水线核心（P2/P3 落地）
  engines/     引擎适配器
  scenarios/   场景负载规划
  deployments/ 部署适配器
  artifacts/   产物契约（P2 落地）
  registry.py  唯一格注册表（8 格，能力显式）

节点/控制器侧脚本仍保持 scripts/ 下的扁平自包含文件（Q18），由适配器调用，
不被本包 import。
"""
__version__ = "0.1.0"
