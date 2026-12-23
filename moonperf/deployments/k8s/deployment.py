"""k8s Deployment 适配器（P1 过渡期：委托编排器的既有实现）。

P2/P3 会把这里委托的函数逐步内移；本阶段先建立端口与唯一分派点。
"""
from utils import flush_agg

from ..base import Deployment, DeploymentError


def _bm():
    """运行期依赖提供者（惰性 import，避免循环依赖）。"""
    import benchmark
    return benchmark


def _derive_worker_specs(plan):
    """进程拓扑 -> worker_specs。

    ``split_pod``（writer_and_reader_in_one_pod=true）：一个 role=client
    Deployment，replicas = 对数，每 pod 内 1 writer + 1 reader 进程；
    有角色（分离模式）：每角色一个 Deployment；无角色：单 pod。
    """
    if (plan or {}).get("split_pod"):
        clients = plan.get("clients") or []
        return [{"kind": "deployment", "role": "client",
                 "replicas": len(clients)}]
    if (plan or {}).get("process_mode") == "single":
        # basic 单角色：单 client pod 承载全部 combo 实例（容器内多进程）
        return [{"kind": "pod"}]
    processes = (plan or {}).get("processes") or []
    roles = []
    for proc in processes:
        role = proc.get("role")
        if role and role not in roles:
            roles.append(role)
    if not roles:
        return [{"kind": "pod"}]
    return [{"kind": "deployment", "role": role,
             "replicas": sum(1 for p in processes if p.get("role") == role)}
            for role in roles]


def _bind_split_pods(cluster, plan, run_label, specs, dry_run, workers):
    """单 pod 双进程：每个 writer/reader pair 绑定到同一个 client pod。

    pod 内固定端口：writer 恒 writer_port_base、reader 恒 reader_port_base
    （不同 pod 网络隔离，同号不冲突）；plan 里的 per-node 端口在此重基。
    """
    clients = plan.get("clients") or []
    writers = plan.get("writers") or []
    readers = plan.get("readers") or []
    processes = [p for p in (plan.get("processes") or []) if p.get("role")]
    if len(clients) != len(writers) or len(clients) != len(readers):
        raise DeploymentError(
            "one-pod plan must have one writer and one reader per client pod "
            "(clients={}, writers={}, readers={})".format(
                len(clients), len(writers), len(readers)))
    spec = next((s for s in (specs or []) if s.get("kind") == "deployment"),
                None)
    replicas = int((spec or {}).get("replicas", 0))
    if replicas != len(clients):
        raise DeploymentError(
            "client deployment replicas {} != pair count {}".format(
                replicas, len(clients)))
    if dry_run:
        pods = ["{}-client-{:03d}".format(run_label, i)
                for i in range(len(clients))]
    else:
        pods = workers.deployment_pods(cluster, run_label, "client")
        if len(pods) < len(clients):
            raise DeploymentError(
                "role client has {}/{} pods (run={})".format(
                    len(pods), len(clients), run_label))
    writer_port = int(plan.get("writer_port_base") or 9101)
    reader_port = int(plan.get("reader_port_base") or 9201)
    for client, writer, reader, pod in zip(clients, writers, readers, pods):
        client["node"] = pod
        writer["node"] = reader["node"] = pod
        writer["port"] = writer_port
        reader["port"] = reader_port
        workers.register_pod(cluster, pod, "client", run_label, dry_run)
    flush_agg("k8s.pods", "[k8s] pods ready: {}/{} (role=client)".format(
        len(pods), len(pods)))
    by_pair = {index: pod for index, pod in enumerate(pods)}
    for proc in processes:
        pair = proc.get("pair_index")
        pod = by_pair.get(pair) if pair is not None else None
        if pod is None:
            raise DeploymentError(
                "one-pod process iid={} has no pair_index mapping".format(
                    proc.get("iid")))
        proc["node"] = pod
        proc["port"] = (writer_port if proc.get("role") == "writer"
                        else reader_port)
    plan["workers"] = sorted(
        {p.get("node") for p in processes if p.get("node")})


def _bind_worker_pods(cluster, plan, ts, cfg_name, specs, dry_run):
    """物化后把 pod 名回填进计划；pod 同时注册为运行时节点。"""
    from . import workers
    from .lifecycle import k8s_run_label
    run_label = k8s_run_label(ts, cfg_name)
    if (plan or {}).get("split_pod"):
        _bind_split_pods(cluster, plan, run_label, specs, dry_run, workers)
        return
    all_processes = (plan or {}).get("processes") or []
    processes = [p for p in all_processes if p.get("role")]
    single = (plan or {}).get("process_mode") == "single"
    if not processes or single:             # 单角色：一个 client pod
        pods = sorted(
            name for name, node in (cluster.get("nodes") or {}).items()
            if node.get("kind") == "k8s-pod"
            and node.get("_run_label") == run_label)
        if single:
            if len(pods) != 1:
                raise DeploymentError(
                    "basic single-role expects 1 client pod (got {}; run={})"
                    .format(len(pods), run_label))
            for proc in all_processes:
                proc["node"] = pods[0]
            for inst in (plan or {}).get("instances") or []:
                inst["node"] = pods[0]
        if pods:
            plan["workers"] = pods
        return
    for spec in specs:
        if spec.get("kind") != "deployment":
            continue
        role = spec.get("role") or ""
        entries = [p for p in processes if p.get("role") == role]
        if dry_run:
            pods = ["{}-{}-{:03d}".format(run_label, role, i)
                    for i in range(len(entries))]
        else:
            pods = workers.deployment_pods(cluster, run_label, role)
            if len(pods) < len(entries):
                raise DeploymentError(
                    "role {} has {}/{} pods (run={})".format(
                        role, len(pods), len(entries), run_label))
        for entry, pod in zip(entries, pods):
            entry["node"] = pod
            workers.register_pod(cluster, pod, role, run_label, dry_run)
        flush_agg("k8s.pods", "[k8s] pods ready: {}/{} (role={})".format(
            len(pods), len(pods), role))
    plan["workers"] = sorted(
        {p.get("node") for p in processes if p.get("node")})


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
        """本次可用的部署目标：集群全部 Ready 节点（legacy _k8s_pipeline_nodes
        同源；master 参与作业，计划期 N 的来源）。pod 是落地后的工作单元，
        不在此处。"""
        bm = _bm()
        return bm._k8s_pipeline_nodes(cluster, False)

    def ensure_workers(self, cluster, plan, *, ts, cfg_name, dry_run=False):
        """物化 ConfigMap + worker_specs（pod / per-role Deployment）+ 绑定。

        worker_specs 由计划拓扑派生（单角色=pod；多角色=每人一个 Deployment），
        物化后把 pod 名回填到计划的进程坐标（引擎不再关心 pod 命名）。
        """
        from . import workers
        workers.ensure_configmap(
            cluster, ts, cfg_name,
            plan.get("scenario_params") or {},
            plan.get("cluster_session") or {}, dry_run)
        specs = plan.get("worker_specs")
        if specs is None:
            specs = _derive_worker_specs(plan)
            plan["worker_specs"] = specs
        for spec in specs:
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
        _bind_worker_pods(cluster, plan, ts, cfg_name, specs, dry_run)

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
                    remote_log_dir="", failing=None, **_kw):
        """失败诊断：``failing`` 实例条目按实例 pinpoint（pod 状态/
        describe 或 ssh IP + 原始日志目录）；否则给出全量 pod 列表 +
        involved 目标的原始日志目录（legacy Case 2 语义）。"""
        bm = _bm()
        entries = [e for e in (failing or [])
                   if isinstance(e, dict) and e.get("node")]
        if entries:
            return bm._report_failing_instances(
                cluster, entries, remote_log_dir, ts, True)
        if not involved:
            return []
        bm._k8s_pods_wide(cluster)
        return bm._raw_log_dirs(cluster, list(involved), remote_log_dir, ts)
