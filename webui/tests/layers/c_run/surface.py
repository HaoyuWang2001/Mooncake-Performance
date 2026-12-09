"""C 层（运行）接口适配：部署端口 + 引擎计划/实例配置 + 新三轴面。

今日同时存在两套物理落点：legacy 端口（``moonperf/deployments/base.py``、
``moonperf/engines/kvtest/``）与 C 重塑面（``moonperf/execution/``）；
物理重构时只改本文件的 import。
"""
from moonperf.deployments.base import (
    Deployment, DeploymentError, deployment_for)
from moonperf.engines.kvtest import config as kvtest_config
from moonperf.engines.kvtest import plan as kvtest_plan
from moonperf.execution.deploy import Deploy
from moonperf.execution.engine import Engine
from moonperf.execution.outcome import RunOutcome, ScenarioFailed
from moonperf.execution.runner import Runner
from moonperf.execution.scenario import Scenario
from moonperf.execution.cells import runner_for

# kvtest 引擎计划
adapt_plan = kvtest_plan.adapt_plan
single_role_plan = kvtest_plan.single_role_plan

# kvtest 实例配置 / 产物命名 / 角色操作
build_instance_config = kvtest_config.build_instance_config
artifact_base = kvtest_config.artifact_base
artifact_prefix = kvtest_config.artifact_prefix
writer_operation = kvtest_config.writer_operation
reader_operation = kvtest_config.reader_operation

__all__ = [
    "Deployment", "DeploymentError", "deployment_for",
    "Runner", "Scenario", "Engine", "Deploy", "runner_for",
    "RunOutcome", "ScenarioFailed",
    "adapt_plan", "single_role_plan", "build_instance_config",
    "artifact_base", "artifact_prefix", "writer_operation",
    "reader_operation",
]
