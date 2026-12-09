"""RecordingDeployment：Deployment 端口的记录式假实现（B/C 层共用）。

记录每次端口调用的方法名与参数；返回值由 ``results`` 按方法名提供。
L0 提供最小实现；L4 按 C 层调用序列契约补全辅助断言。
"""
from moonperf.deployments.base import Deployment


class RecordingDeployment(Deployment):
    name = "recording"

    def __init__(self, cluster=None, results=None):
        self.cluster = dict(cluster or {})
        self.results = dict(results or {})
        self.calls = []

    # -- 记录辅助 ------------------------------------------------------
    def _rec(self, method, **kwargs):
        self.calls.append((method, kwargs))
        return self.results.get(method)

    def calls_of(self, method):
        return [kw for name, kw in self.calls if name == method]

    def methods(self):
        return [name for name, _ in self.calls]

    # -- Deployment 端口 ----------------------------------------------
    def prepare_run(self, cluster, *, ts, dry_run=False):
        return self._rec("prepare_run", cluster=cluster, ts=ts,
                         dry_run=dry_run)

    def cluster_targets(self, cluster):
        return self._rec("cluster_targets", cluster=cluster)

    def ensure_workers(self, cluster, plan, *, ts, cfg_name, dry_run=False):
        return self._rec("ensure_workers", cluster=cluster, plan=plan,
                         ts=ts, cfg_name=cfg_name, dry_run=dry_run)

    def ship_payloads(self, cluster, plan, files, *, ts, cfg_name,
                      dry_run=False):
        return self._rec("ship_payloads", cluster=cluster, plan=plan,
                         files=files, ts=ts, cfg_name=cfg_name,
                         dry_run=dry_run)

    def exec(self, target, cmd, *, dry_run=False):
        return self._rec("exec", target=target, cmd=cmd, dry_run=dry_run)

    def push(self, target, local_files, remote_dir):
        return self._rec("push", target=target, local_files=local_files,
                         remote_dir=remote_dir)

    def pull(self, target, remote_glob, local_dir):
        return self._rec("pull", target=target, remote_glob=remote_glob,
                         local_dir=local_dir)

    def wait_ready(self, cluster, plan, *, timeout_s, dry_run=False):
        return self._rec("wait_ready", cluster=cluster, plan=plan,
                         timeout_s=timeout_s, dry_run=dry_run)

    def teardown(self, cluster, *, trigger, targets=None, dry_run=False,
                 globals_cfg=None):
        return self._rec("teardown", cluster=cluster, trigger=trigger,
                         targets=targets, dry_run=dry_run,
                         globals_cfg=globals_cfg)

    def profiling_targets(self, cluster, involved, *, ts, cfg_name):
        return self._rec("profiling_targets", cluster=cluster,
                         involved=involved, ts=ts, cfg_name=cfg_name)

    def diagnostics(self, cluster, involved, **kwargs):
        return self._rec("diagnostics", cluster=cluster, involved=involved,
                         **kwargs)
