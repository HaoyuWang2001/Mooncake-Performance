"""B 层（编排）接口适配：runner 入口。

B 的行为契约主体是现有金字塔（cells 契约 + runner contract/stages +
mock/k8s e2e）；本 surface 只供 ``layers/b_orchestration`` 的端口级契约
（RecordingDeployment + dry-run 调用序列）使用。
"""
import benchmark

_scenario_runner = benchmark._scenario_runner
run_basic_scenario = benchmark.run_basic_scenario
run_pipeline_scenario = benchmark.run_pipeline_scenario
run_kvtest_scenario = benchmark.run_kvtest_scenario
