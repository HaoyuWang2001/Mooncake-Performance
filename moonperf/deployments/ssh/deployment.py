"""ssh Deployment 适配器（P1 过渡期：节点/传输直通，无生命周期）。"""
from ..base import Deployment, DeploymentError


def _bm():
    import benchmark
    return benchmark


class SSHDeployment(Deployment):
    name = "ssh"

    def __init__(self, cluster):
        self.cluster = cluster

    def prepare_run(self, cluster, *, ts, dry_run=False):
        return None                     # 直连节点：无命名空间/工作区

    def teardown(self, cluster, *, trigger, targets=None, dry_run=False,
                 globals_cfg=None):
        bm = _bm()
        if trigger not in ("stop", "cleanup"):
            return
        bm.reap_state_entries(cluster)
        if trigger == "cleanup":
            if globals_cfg is None:
                raise DeploymentError("ssh cleanup 需要 globals_cfg")
            bm.cleanup_cluster(cluster, globals_cfg, dry_run=dry_run)

    def cluster_targets(self, cluster):
        return sorted(n for n in (cluster.get("nodes") or {})
                      if not str(n).startswith("_"))

    def ensure_workers(self, cluster, plan, *, ts, cfg_name):
        return None

    def ship_payloads(self, cluster, files, remote_dir, *, ts, cfg_name,
                      scenario_params=None, cluster_session=None,
                      targets=None, dry_run=False):
        bm = _bm()
        return bm.deploy_scripts(cluster, list(targets or []),
                                 scenario_params or {}, cluster_session or {},
                                 remote_dir, remote_dir, dry_run=dry_run)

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
        return None

    def profiling_targets(self, cluster, involved, *, ts, cfg_name,
                          matrix=None, dry=False):
        return list(involved)

    def diagnostics(self, cluster, involved, *, ts=None, remote_log_dir="",
                    **_kw):
        bm = _bm()
        return bm._raw_log_dirs(cluster, list(involved), remote_log_dir, ts)
