"""C 层 · 运行：Runner 抽象父类 + 三条轴 + 8 个绑定类。

公共面：``Runner``、``runner_for(workload)``、``deploy_for(name)``、
``RunOutcome``、``ScenarioFailed``（B 消费的命名契约）。
"""
from moonperf.execution.cells import runner_for
from moonperf.execution.deploy import Deploy, K8sDeploy, SshDeploy
from moonperf.execution.outcome import RunOutcome, ScenarioFailed
from moonperf.execution.runner import Runner

__all__ = ["Runner", "Deploy", "K8sDeploy", "SshDeploy",
           "runner_for", "deploy_for", "RunOutcome", "ScenarioFailed"]

_DEPLOYS = {"ssh": SshDeploy, "k8s": K8sDeploy}


def deploy_for(name):
    """按部署轴取轴对象（供编排层的运行级操作调用部署机械动作）。"""
    if name not in _DEPLOYS:
        raise RuntimeError("unknown deploy {!r}".format(name))
    return _DEPLOYS[name]()
