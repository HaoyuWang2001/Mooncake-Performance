"""k8s Deployment 适配器（P1 过渡期：委托编排器的既有实现）。

P2/P3 会把这里委托的函数逐步内移；本阶段先建立端口与唯一分派点。
"""
from ..base import Deployment


def _bm():
    """运行期依赖提供者（惰性 import，避免循环依赖）。"""
    import benchmark
    return benchmark


class K8sDeployment(Deployment):
    name = "k8s"

    def __init__(self, cluster):
        self.cluster = cluster

    # ---- 生命周期 ------------------------------------------------------
    def prepare_run(self, cluster, *, ts, dry_run=False):
        bm = _bm()
        bm.k8s_workspace_dirs(cluster, dry_run=dry_run)
        bm.k8s_prerun(cluster, dry_run=dry_run)
        bm.ensure_k8s_namespace(cluster, ts, dry_run=dry_run)

    def teardown(self, cluster, *, trigger, targets=None, dry_run=False,
                 globals_cfg=None):
        bm = _bm()
        if trigger == "exit" and cluster.get("_k8s_keep_ns"):
            return
        if trigger in ("exit", "stop", "cleanup"):
            bm.cleanup_k8s_namespace(cluster, dry_run=dry_run)
        if trigger == "cleanup":
            bm.cleanup_k8s_workspace(cluster, dry_run=dry_run)

    # ---- 目标 / 分发 / 执行 -------------------------------------------
    def cluster_targets(self, cluster):
        return sorted(n for n in (cluster.get("nodes") or {})
                      if not str(n).startswith("_"))

    def ensure_workers(self, cluster, plan, *, ts, cfg_name):
        # pod/Deployment 物化由场景部署步骤完成（P2/P3 收口到端口）
        return None

    def ship_payloads(self, cluster, files, remote_dir, *, ts, cfg_name,
                      scenario_params=None, cluster_session=None):
        bm = _bm()
        return bm.ensure_configmap(cluster, scenario_params or {},
                                   cluster_session or {}, ts, cfg_name,
                                   dry_run=False)

    def exec(self, target, cmd, *, dry_run=False):
        bm = _bm()
        node = bm.get_node(self.cluster, target) if isinstance(target, str) else target
        return bm.ssh_check_output(node["ip"], node, cmd, dry_run=dry_run)

    def push(self, target, local_files, remote_dir):
        bm = _bm()
        node = bm.get_node(self.cluster, target) if isinstance(target, str) else target
        return bm.scp_push(node["ip"], node, local_files, remote_dir)

    def pull(self, target, remote_glob, local_dir):
        bm = _bm()
        node = bm.get_node(self.cluster, target) if isinstance(target, str) else target
        return bm.scp_pull(node["ip"], node, remote_glob, local_dir)

    def wait_ready(self, cluster, plan, *, timeout_s):
        # 场景代码负责具体 pod 就绪（P2/P3 收口）
        return None

    # ---- 监控 / 诊断 ---------------------------------------------------
    def profiling_targets(self, cluster, involved, *, ts, cfg_name,
                          matrix=None, dry=False):
        bm = _bm()
        return bm._profiling_targets(cluster, matrix or {}, list(involved),
                                     ts, cfg_name, dry=dry)

    def diagnostics(self, cluster, involved, *, ts=None, cfg_name=None,
                    **_kw):
        bm = _bm()
        if not (ts and cfg_name):
            return []
        return bm._k8s_run_pods(cluster, ts, cfg_name)
