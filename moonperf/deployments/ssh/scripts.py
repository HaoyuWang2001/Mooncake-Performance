"""部署维度 · ssh 脚本分发：per-node env.sh + 脚本包 + trace 树 + chmod。"""
import os
import shutil
import tempfile

from utils import log, log_detail, run_ssh, scp_push

from ..envgen import build_env_content
from ..payloads import SSH_FILES, SCRIPTS_DIR, env_mooncake_path, \
    trace_tree_payload


def deploy_scripts(cluster, plan, dry_run=False):
    """向计划内每个节点分发脚本包（env.sh 按节点 fabric_ip 现场生成）。"""
    from utils import get_node
    scenario_params = plan.get("scenario_params") or {}
    cluster_session = plan.get("cluster_session") or {}
    remote_scripts = plan.get("remote_dir") or ""
    remote_log_dir = plan.get("remote_log_dir") or ""
    mooncake_env = env_mooncake_path()
    for node_name in plan.get("workers") or []:
        n = get_node(cluster, node_name)
        if n.get("kind") == "k8s-pod" or n.get("_pod"):
            # k8s：脚本经 ConfigMap 只读挂载；只需确认日志目录存在
            log_detail("[k8s] pod {}: scripts via configmap (ro at {}), "
                       "log dir {}".format(n.get("_pod", "?"), remote_scripts,
                                           remote_log_dir))
            run_ssh(n["ip"], n, "mkdir -p {}".format(remote_log_dir),
                    dry_run=dry_run)
            continue
        fab = n.get("fabric_ip", n.get("ip", ""))
        exclude = n.get("exclude_cpus", "") or cluster.get("exclude_cpus", "") or ""
        local = tempfile.mkdtemp(prefix="mc-scripts-")
        try:
            env_sh = os.path.join(local, "env.sh")
            with open(env_sh, "w", encoding="utf-8", newline="\n") as f:
                f.write(build_env_content(scenario_params, cluster_session,
                                          fab, exclude_cpus=str(exclude)))
            log("env.sh written (node={}, fabric_ip={}, exclude_cpus={})"
                .format(node_name, fab, exclude or "-"))
            push_files = [env_sh]
            for fname, src_dir in SSH_FILES:
                if src_dir is None:
                    continue
                push_files.append(os.path.join(src_dir, fname))
            for fname, src_dir in trace_tree_payload()[1]:
                push_files.append(os.path.join(src_dir, fname))
            if os.path.exists(mooncake_env):
                push_files.append(mooncake_env)
            run_ssh(n["ip"], n,
                    "mkdir -p {} {}".format(remote_scripts, remote_log_dir),
                    dry_run=dry_run)
            scp_push(n["ip"], n, push_files, remote_scripts, dry_run=dry_run)
            run_ssh(n["ip"], n,
                    "chmod +x {} {} {} {}".format(
                        remote_scripts + "/env.sh",
                        remote_scripts + "/run_benchmark_basic.sh",
                        remote_scripts + "/run_benchmark_pipeline.sh",
                        remote_scripts + "/run_kvtest.sh"),
                    dry_run=dry_run)
        finally:
            shutil.rmtree(local, ignore_errors=True)
