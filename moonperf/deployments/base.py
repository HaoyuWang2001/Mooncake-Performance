"""Deployment 端口：部署维度的唯一抽象（Q1/Q2/Q4）。

调用方只经由本端口执行部署 / 分发 / 执行 / 回拉 / 清理 / 监控目标 / 诊断；
不得在调用方判断具体部署类型（``is_*`` 之类的分支收进适配器）。

约束：
- 适配器只依赖本模块与共享传输（``utils``），不 import engines/scenarios；
- 端口方法只接受通用对象（cluster dict、目标名列表、载荷文件列表），
  不出现引擎/场景概念。
"""


class DeploymentError(RuntimeError):
    """部署操作失败（端口统一错误类型）。"""


class Deployment(object):
    """部署端口。方法语义对调用方一致，具体实现由适配器提供。"""

    name = ""

    def activate(self, cluster):
        """开跑前活化：在 cluster 上挂运行期对象，返回激活信息 dict。

        部署特有差异（控制器 / 命名空间设置 / 节点丰富）收在适配器里；
        调用方只读返回的通用信息，不判断部署类型。
        """
        raise NotImplementedError

    def prepare_run(self, cluster, *, ts, dry_run=False):
        """run 级准备（命名空间/prerun 等）；无生命周期差异的部署为空操作。"""
        raise NotImplementedError

    def cluster_targets(self, cluster):
        """本次可用的部署目标（节点名列表）。"""
        raise NotImplementedError

    def ensure_workers(self, cluster, plan, *, ts, cfg_name, dry_run=False):
        """按计划物化工作目标（如 Pod/Deployment）；直连节点部署为空操作。"""
        raise NotImplementedError

    def ship_payloads(self, cluster, plan, files, *, ts, cfg_name,
                      dry_run=False):
        """把节点侧载荷（脚本/配置）分发到计划内各目标。"""
        raise NotImplementedError

    def exec(self, target, cmd, *, dry_run=False):
        """在目标上执行命令并返回 stdout。"""
        raise NotImplementedError

    def push(self, target, local_files, remote_dir):
        raise NotImplementedError

    def pull(self, target, remote_glob, local_dir):
        raise NotImplementedError

    def wait_ready(self, cluster, plan, *, timeout_s, dry_run=False):
        raise NotImplementedError

    def teardown(self, cluster, *, trigger, targets=None, dry_run=False,
                 globals_cfg=None):
        """按触发器清理（success / failure / stop / cleanup）。"""
        raise NotImplementedError

    def profiling_targets(self, cluster, involved, *, ts, cfg_name):
        raise NotImplementedError

    def diagnostics(self, cluster, involved, **kwargs):
        """失败诊断的只读快照（目标状态/事件或远端目录）。"""
        raise NotImplementedError


def deployment_for(cluster):
    """按显式 ``_deploy`` 键构造适配器（k8s|ssh）；缺失/未知即报错。"""
    deploy = (cluster or {}).get("_deploy")
    if deploy == "k8s":
        from .k8s.deployment import K8sDeployment
        return K8sDeployment(cluster)
    if deploy == "ssh":
        from .ssh.deployment import SSHDeployment
        return SSHDeployment(cluster)
    raise DeploymentError(
        "cluster 缺少显式 _deploy（k8s|ssh），当前 {!r}".format(deploy))
