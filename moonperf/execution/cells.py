"""C 层 · 8 个绑定类：每个三元组一个类，每个类只声明三条轴、零逻辑。

逻辑按轴各写一次（scenario.py / engine.py / deploy.py）；绑定类是
"格子"的命名落点，也是未来某个格子确实需要特殊行为时的覆写入口。
"""
from moonperf.execution.deploy import K8sDeploy, SshDeploy
from moonperf.execution.engine import Kvtest, Python
from moonperf.execution.runner import Runner
from moonperf.execution.scenario import Basic, Pipeline


class PythonSshBasicRunner(Runner):
    scenario, engine, deploy = Basic(), Python(), SshDeploy()


class PythonSshPipelineRunner(Runner):
    scenario, engine, deploy = Pipeline(), Python(), SshDeploy()


class PythonK8sBasicRunner(Runner):
    scenario, engine, deploy = Basic(), Python(), K8sDeploy()


class PythonK8sPipelineRunner(Runner):
    scenario, engine, deploy = Pipeline(), Python(), K8sDeploy()


class KvtestSshBasicRunner(Runner):
    scenario, engine, deploy = Basic(), Kvtest(), SshDeploy()


class KvtestSshPipelineRunner(Runner):
    scenario, engine, deploy = Pipeline(), Kvtest(), SshDeploy()


class KvtestK8sBasicRunner(Runner):
    scenario, engine, deploy = Basic(), Kvtest(), K8sDeploy()


class KvtestK8sPipelineRunner(Runner):
    scenario, engine, deploy = Pipeline(), Kvtest(), K8sDeploy()


# 与 moonperf/registry.py 的 8 格一一对应
_RUNNERS = {
    ("python", "basic", "ssh"): PythonSshBasicRunner,
    ("python", "basic", "k8s"): PythonK8sBasicRunner,
    ("python", "pipeline", "ssh"): PythonSshPipelineRunner,
    ("python", "pipeline", "k8s"): PythonK8sPipelineRunner,
    ("kvtest", "basic", "ssh"): KvtestSshBasicRunner,
    ("kvtest", "basic", "k8s"): KvtestK8sBasicRunner,
    ("kvtest", "pipeline", "ssh"): KvtestSshPipelineRunner,
    ("kvtest", "pipeline", "k8s"): KvtestK8sPipelineRunner,
}


def runner_for(workload):
    """按 workload 的三元组取绑定类实例；未注册的格子显式拒绝。"""
    key = (workload["engine"], workload["scenario"], workload["deploy"])
    if key not in _RUNNERS:
        raise RuntimeError("unsupported cell {}".format(key))
    return _RUNNERS[key]()
