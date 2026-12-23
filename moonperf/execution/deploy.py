"""C 层 · 部署轴：传输通道与资源生命周期的真实实现。

组成：
- 既有 Deployment 端口（deployments/{ssh,k8s}）承载 run 级生命周期与
  分发/执行/回拉（过渡实现，工作单元的物化逻辑随 C3 收口）；
- remove-keys 门控（remove_keys.py）、残留 reap 与 run 级工作单元删除
  （cleanup.py）在本层新实现；容量探测（capacity.py）与会合树清理
  （本文件的 etcd 原语）也在此层。

约束：不出现引擎实现或场景逻辑——计划数据一律来自参数。
"""
import json
import os
import shlex
import sys

from utils import log

from moonperf.core import paths as core_paths
from moonperf.deployments import session as _deploy_session
from moonperf.deployments.base import deployment_for
from moonperf.execution import capacity, cleanup, remove_keys


def _plan_name(plan):
    return (plan or {}).get("name") or ""


class Deploy:
    name = ""
    # k8s 禁用 ssh 时代的 client_node（报表主节点取物化 worker）
    ignores_client_node = False

    def _port(self, ctx):
        cluster = ctx["cluster"]
        port = cluster.get("_deployment")
        if port is None:
            port = deployment_for(cluster)
            cluster["_deployment"] = port
        return port

    # ---- run 级准备（B 的 prerun 调用）----
    def activate(self, ctx):
        """集群活化：控制器/命名空间设置/节点丰富；k8s 信息入 globals。"""
        cluster = ctx["cluster"]
        port = deployment_for(cluster)
        cluster["_deployment"] = port
        info = port.activate(cluster) or {}
        settings = info.get("settings") or {}
        if settings:
            ctx["globals"]["_pod_workspace"] = settings["pod_workspace"]

    def cluster_targets(self, ctx):
        """本次 run 的部署工作节点集（计划期 N 的唯一来源；端口提供）。"""
        return list(self._port(ctx).cluster_targets(ctx["cluster"]) or [])

    def log_settings(self, ctx):
        """部署通道的启动参数摘要行（无专属行的通道为空操作）。"""
        return None

    def probe_store_capacity(self, ctx):
        """探测 master 指标并解析有效容量（WARN-only）；写 globals。"""
        capacity.discover_store_capacity(ctx["cluster"], ctx["globals"])
        capacity.log_store_capacity(ctx["globals"])

    def wipe_rendezvous_tree(self, ctx):
        """清掉上次崩溃运行遗留的整棵会合树（WARN-only）。"""
        endpoints = (ctx.get("globals") or {}).get("etcd_endpoints") or ""
        endpoints = endpoints.strip() if isinstance(endpoints, str) else ""
        if not endpoints:
            return
        try:
            n = _etcd_delete_prefix(ctx["cluster"], endpoints, "mcbench/")
            if n:
                log("[k8s-pipeline] etcd: wiped {} stale mcbench/ keys".format(
                    n))
        except Exception as exc:                   # noqa: BLE001
            log("[WARN] etcd stale-key wipe failed: {}".format(exc))

    # ---- workload 级机械动作 ----
    def create_workers(self, ctx, plan):
        port = self._port(ctx)
        port.ensure_workers(ctx["cluster"], plan, ts=ctx["ts"],
                            cfg_name=_plan_name(plan),
                            dry_run=ctx["dry_run"])
        port.wait_ready(ctx["cluster"], plan, timeout_s=300,
                        dry_run=ctx["dry_run"])

    def upload_files(self, ctx, plan, files):
        port = self._port(ctx)
        port.ship_payloads(ctx["cluster"], plan, list(files), ts=ctx["ts"],
                           cfg_name=_plan_name(plan),
                           dry_run=ctx["dry_run"])

    def exec(self, ctx, worker, command, **kwargs):
        return self._port(ctx).exec(worker, command, dry_run=ctx["dry_run"])

    def exec_long(self, ctx, worker, command, *, label, expected_s=None,
                  pids_file=None, cfg_name=None, marker=None,
                  heartbeat=None):
        """阻塞到结束的长命令：进度行 + 心跳 + 停止 + pids 台账。"""
        from moonperf.execution import longrun
        return longrun.run_long(
            ctx, worker, command, label, expected_s=expected_s,
            pids_file=pids_file, cfg_name=cfg_name, marker=marker,
            heartbeat=heartbeat)

    def http(self, ctx, worker, port, path, *, timeout=5, method="POST"):
        """在目标节点/pod 内 loopback curl 受管进程的 HTTP 端点。

        orchestrator 不能假设可直达 pod IP / fabric 网络；legacy 同款做法是
        在传输通道内部 curl 127.0.0.1。返回 True 仅当 HTTP 200。
        dry-run：不触达节点，按成功处理（只打印计划）。
        """
        if ctx.get("dry_run"):
            return True
        cmd = ("curl -s --noproxy '*' --connect-timeout 2 --max-time {} "
               "-X {} -o /dev/null -w '%{{http_code}}' "
               "http://127.0.0.1:{}{}").format(timeout, method, port, path)
        try:
            out = self._port(ctx).exec(worker, cmd, dry_run=ctx["dry_run"])
        except Exception:                          # noqa: BLE001
            return False                            # 连接未就绪（健康门轮询）
        return str(out).strip() == "200"

    def pull_files(self, ctx, plan, pattern, to, *, worker=None):
        if ctx["dry_run"]:
            log("[dry-run] would pull {} -> {}".format(pattern, to))
            return []
        port = self._port(ctx)
        workers = [worker] if worker else list((plan or {}).get("workers") or [])
        pulled = []
        for w in workers:
            pulled.extend(port.pull(w, pattern, to) or [])
        return pulled

    def remove_keys(self, ctx, workload, scope, target=None):
        """scope ∈ {pre-run, run, config-end, full}；返回是否真的执行。"""
        return remove_keys.run(self._port(ctx), ctx, workload, scope,
                               target or {})

    def cleanup_workers(self, ctx, plan):
        """进程级幂等收尾：杀本 workload 在 .state 台账里的残留进程。"""
        cleanup.reap_state_entries(ctx, cfg_name=_plan_name(plan) or None)

    def report_failing(self, ctx, plan, exc):
        """失败诊断（B 在 [FAIL] 行之后调用；best-effort，绝不抛）。

        ``exc`` 带 ``.failing``（如健康门超时的 InstanceGateError）时按
        实例 pinpoint：pod 未就绪给 describe，pod Running 给 ssh IP +
        原始日志目录；否则退回 ``plan["workers"]`` 的原始日志目录。
        """
        if ctx.get("dry_run"):
            return
        try:
            port = self._port(ctx)
            failing = list(getattr(exc, "failing", None) or [])
            involved = list((plan or {}).get("workers") or [])
            port.diagnostics(
                ctx["cluster"], involved, ts=ctx.get("ts"),
                cfg_name=_plan_name(plan),
                remote_log_dir=(plan or {}).get("remote_log_dir") or "",
                failing=failing)
        except Exception as diag_exc:              # noqa: BLE001
            log("[WARN] failure diagnostics failed: {}".format(diag_exc))

    # ---- run 级机械动作（B 的 lifecycle / prerun 调用）----
    def prepare_environment(self, ctx):
        self._port(ctx).prepare_run(ctx["cluster"], ts=ctx["ts"],
                                    dry_run=ctx["dry_run"])

    def cleanup_leftovers(self, ctx):
        """上次运行残留：k8s 命名空间 + .state 台账（幂等）。"""
        if (ctx.get("cluster") or {}).get("_controller") is not None:
            cleanup.reap_k8s_namespaces(ctx)
        cleanup.reap_state_entries(ctx)

    def cleanup_on_exit(self, ctx):
        self._port(ctx).teardown(ctx["cluster"], trigger="exit",
                                 dry_run=ctx["dry_run"])

    def cleanup_on_stop(self, ctx):
        self._port(ctx).teardown(ctx["cluster"], trigger="stop",
                                 dry_run=ctx["dry_run"])

    def cleanup_cluster(self, ctx):
        self._port(ctx).teardown(ctx["cluster"], trigger="cleanup",
                                 dry_run=ctx["dry_run"],
                                 globals_cfg=ctx.get("globals"))

    def cleanup_run_workers(self, ctx):
        """方案甲：run 收尾统一删除本 run 建过的 pod/Deployment/ConfigMap。"""
        cleanup.delete_run_workers(ctx)


class SshDeploy(Deploy):
    """直连节点（ssh/scp）。"""

    name = "ssh"


class K8sDeploy(Deploy):
    """k8s（kubectl / pod / 命名空间）。"""

    name = "k8s"
    ignores_client_node = True

    def log_settings(self, ctx):
        from moonperf.deployments.k8s import lifecycle as k8s_lifecycle
        ks = k8s_lifecycle.k8s_settings(ctx["cluster"])
        tmpl = k8s_lifecycle._pod_template_path(ctx["cluster"])
        log("[k8s] namespace={} | image={} | yaml={}".format(
            ks["namespace"], ks["image"],
            os.path.relpath(tmpl, core_paths.ROOT)))
        log("[k8s] workspace: controller={} pod={}".format(
            ks["controller_workspace"], ks["pod_workspace"]))

    def cleanup_workers(self, ctx, plan):
        """k8s 进程随 pod 生命周期；工作单元统一在 run 级删除（方案甲）。"""
        return None


# ---- etcd 会合树原语（run 级；orchestrator 侧，不触达场景/引擎）----------
def _bench_etcd():
    """scripts/bench_etcd.py（stdlib 网关客户端；同 benchmark.py 的引入方式）。"""
    scripts = os.path.join(core_paths.ROOT, "scripts")
    if scripts not in sys.path:
        sys.path.insert(0, scripts)
    import bench_etcd
    return bench_etcd


def _etcd_http_urls(cluster, endpoints):
    """网关基址：k8s 模式先经控制器解析 Service DNS（并缓存）。"""
    et = _bench_etcd()
    if cluster is not None and cluster.get("_controller") is not None:
        cache = cluster.setdefault("_etcd_resolved", {})
        if endpoints not in cache:
            try:
                cache[endpoints] = _deploy_session.resolve_k8s_addr(
                    endpoints, cluster)
            except Exception as exc:               # noqa: BLE001
                log("[WARN] etcd endpoint resolution via controller: {}".format(
                    exc))
                cache[endpoints] = endpoints
        endpoints = cache[endpoints] or endpoints
    return et.endpoint_urls(endpoints)


def _controller_etcd_post(cluster, endpoints, path, payload, timeout):
    """经控制器向 etcd 网关 POST（k8s 模式编排器不可直达集群内 etcd）。"""
    from utils import controller_exec
    c = cluster["_controller"]
    body = json.dumps(payload)
    last = None
    for url in _etcd_http_urls(cluster, endpoints):
        cmd = ("curl -s --max-time {t} -X POST "
               "-H 'Content-Type: application/json' -d {d} {u}").format(
                   t=int(max(1, timeout)), d=shlex.quote(body),
                   u=shlex.quote(url + path))
        out, rc = controller_exec(c, cmd)
        if rc == 0 and out.strip():
            try:
                return json.loads(out)
            except ValueError:
                last = "bad json: {}".format(out.strip()[:120])
        else:
            last = (out or "").strip()[:120]
    raise RuntimeError("etcd gateway {} failed via controller: {}".format(
        path, last))


def _etcd_delete_prefix(cluster, endpoints, prefix, timeout=5):
    """前缀删除：k8s 经控制器；ssh 直连。返回删除键数。"""
    et = _bench_etcd()
    if cluster is not None and cluster.get("_controller") is not None:
        payload = {"key": et._b64(prefix),
                   "range_end": et._b64(et._prefix_end(prefix))}
        out = _controller_etcd_post(cluster, endpoints, "/v3/kv/deleterange",
                                    payload, timeout)
        return int(out.get("deleted", 0) or 0)
    return et.kv_delete_prefix(endpoints, prefix, timeout)


def _etcd_range(cluster, endpoints, prefix, timeout=5):
    """前缀扫描：k8s 经控制器；ssh 直连。返回 {key: value}。"""
    et = _bench_etcd()
    if cluster is not None and cluster.get("_controller") is not None:
        payload = {"key": et._b64(prefix),
                   "range_end": et._b64(et._prefix_end(prefix))}
        out = _controller_etcd_post(cluster, endpoints, "/v3/kv/range",
                                    payload, timeout)
        kvs = out.get("kvs") or []
        return {et._unb64(kv["key"]): et._unb64(kv.get("value", ""))
                for kv in kvs}
    return et.kv_range(endpoints, prefix, timeout)
