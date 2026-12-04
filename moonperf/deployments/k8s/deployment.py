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
        if trigger == "exit":
            if not cluster.get("_k8s_keep_ns"):
                bm.cleanup_k8s_namespace(cluster, dry_run=dry_run)
            return
        if trigger == "stop":
            bm.cleanup_k8s_namespace(cluster, dry_run=dry_run)
            cluster.pop("_k8s_keep_ns", None)
            bm.reap_state_entries(cluster)
            return
        if trigger == "cleanup":
            bm.cleanup_k8s_namespace(cluster, dry_run=dry_run)
            bm.cleanup_k8s_workspace(cluster, dry_run=dry_run)
            bm.reap_state_entries(cluster)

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
        """involved pods + 每宿主机一个监控 DaemonSet 伪节点（失败回退到 pod 级）。"""
        bm = _bm()
        if not matrix or bm.prof_core is None:
            return list(involved)
        tools = (matrix or {}).get("tools") or {}
        if not any((tools.get(t) or {}).get("enabled")
                   for t in bm.prof_core.MONITOR_ARTIFACTS):
            return list(involved)
        if cluster.get("_controller") is None:
            return list(involved)
        try:
            monitor_pods = bm.ensure_k8s_monitor_daemonset(
                cluster, ts, cfg_name, list(involved), dry)
        except Exception as exc:
            bm.log("[WARN] [profile] monitor DaemonSet unavailable -> "
                   "falling back to pod-level monitors: {}".format(exc))
            return list(involved)
        return list(involved) + [p for p in monitor_pods
                                 if p not in involved]

    def diagnostics(self, cluster, involved, *, ts=None, cfg_name=None,
                    **_kw):
        bm = _bm()
        if not (ts and cfg_name):
            return []
        return bm._k8s_run_pods(cluster, ts, cfg_name)
