"""k8s Deployment 适配器（P1 过渡期：委托编排器的既有实现）。

P2/P3 会把这里委托的函数逐步内移；本阶段先建立端口与唯一分派点。
"""
from ..base import Deployment, DeploymentError


def _bm():
    """运行期依赖提供者（惰性 import，避免循环依赖）。"""
    import benchmark
    return benchmark


class K8sDeployment(Deployment):
    name = "k8s"

    def __init__(self, cluster):
        self.cluster = cluster

    # ---- 生命周期 ------------------------------------------------------
    def activate(self, cluster):
        """控制器 + 命名空间设置 + 节点丰富（fail fast），打印身份信息。"""
        from . import lifecycle as k8s_lifecycle
        controller = k8s_lifecycle.build_controller(cluster)
        cluster["_controller"] = controller
        settings = k8s_lifecycle.k8s_settings(cluster)
        k8s_lifecycle.enrich_k8s_nodes(cluster)
        k8s_lifecycle.log_controller_info(controller)
        return {"controller": controller, "settings": settings,
                "template": k8s_lifecycle._pod_template_path(cluster)}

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

    def ensure_workers(self, cluster, plan, *, ts, cfg_name, dry_run=False):
        """物化 ConfigMap + 计划声明的 worker_specs（pod / per-role Deployment）。"""
        from . import workers
        workers.ensure_configmap(
            cluster, ts, cfg_name,
            plan.get("scenario_params") or {},
            plan.get("cluster_session") or {}, dry_run)
        for spec in plan.get("worker_specs") or []:
            kind = spec.get("kind")
            if kind == "pod":
                workers.ensure_pod(cluster, ts, cfg_name, dry_run)
            elif kind == "deployment":
                workers.ensure_deployment(
                    cluster, ts, cfg_name, spec.get("role") or "",
                    int(spec.get("replicas", 1)), dry_run)
            else:
                raise DeploymentError(
                    "unknown worker_specs kind {!r}".format(kind))

    def ship_payloads(self, cluster, plan, files, *, ts, cfg_name,
                      dry_run=False):
        """脚本经 ConfigMap 只读挂载；此处仅确保各 pod 日志目录存在。"""
        from utils import get_node, run_ssh
        from .lifecycle import k8s_run_label
        remote_log_dir = plan.get("remote_log_dir") or ""
        run_label = k8s_run_label(ts, cfg_name)
        for name, node in (cluster.get("nodes") or {}).items():
            if node.get("kind") != "k8s-pod":
                continue
            if node.get("_run_label") != run_label:
                continue
            n = get_node(cluster, name)
            run_ssh(n["ip"], n, "mkdir -p {}".format(remote_log_dir),
                    dry_run=dry_run)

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

    def wait_ready(self, cluster, plan, *, timeout_s, dry_run=False):
        """物化时已逐工作单元等待就绪（ensure_pod / ensure_deployment）。"""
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
