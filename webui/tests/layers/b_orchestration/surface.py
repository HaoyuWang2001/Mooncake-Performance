"""B 层（编排）接口适配：legacy runner 入口 + 新编排面。

今日 B 的实现同时存在于 ``benchmark.py``（现役编排，逐批退役）与
``moonperf/orchestration/``（新主链）；物理迁移时只改本文件的 import。
"""
import benchmark

from moonperf.execution import RunOutcome, ScenarioFailed, runner_for
from moonperf.orchestration import run

_scenario_runner = benchmark._scenario_runner
run_basic_scenario = benchmark.run_basic_scenario
run_pipeline_scenario = benchmark.run_pipeline_scenario
run_kvtest_scenario = benchmark.run_kvtest_scenario

__all__ = ["run", "runner_for", "RunOutcome", "ScenarioFailed",
           "_scenario_runner", "run_basic_scenario",
           "run_pipeline_scenario", "run_kvtest_scenario"]
