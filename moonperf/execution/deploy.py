"""C 层 · 部署轴：传输通道与资源生命周期的真实实现。

组成：
- 既有 Deployment 端口（deployments/{ssh,k8s}）承载 run 级生命周期与
  分发/执行/回拉（过渡实现，工作单元的物化逻辑随 C3 收口）；
- remove-keys 门控（remove_keys.py）、残留 reap 与 run 级工作单元删除
  （cleanup.py）在本层新实现。

约束：不出现引擎实现或场景逻辑——计划数据一律来自参数。
"""
from utils import log

from moonperf.deployments.base import deployment_for
from moonperf.execution import cleanup, remove_keys


def _plan_name(plan):
    return (plan or {}).get("name") or ""


class Deploy:
    name = ""

    def _port(self, ctx):
        return deployment_for(ctx["cluster"])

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
        """
        cmd = ("curl -s --noproxy '*' --connect-timeout 2 --max-time {} "
               "-X {} -o /dev/null -w '%{{http_code}}' "
               "http://127.0.0.1:{}{}").format(timeout, method, port, path)
        out = self._port(ctx).exec(worker, cmd, dry_run=ctx["dry_run"])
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

    def cleanup_workers(self, ctx, plan):
        """k8s 进程随 pod 生命周期；工作单元统一在 run 级删除（方案甲）。"""
        return None
