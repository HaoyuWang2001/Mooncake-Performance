"""C 层 · 收尾机械：残留进程/命名空间 reap、run 级工作单元删除。

.state 台账见 deployments/state.py；k8s 模式下进程行由命名空间删除覆盖，
只保留命名空间行等待下次运行回收（与 legacy 语义一致）。
"""
import time

from utils import controller_run, get_node, log, ssh_check_output

from moonperf.deployments.k8s.lifecycle import _configmap_name, k8s_settings
from moonperf.deployments.state import state_load, state_write

_DEFAULT_MARKER = "mooncake_benchmark_client"


def _marker_probe(marker):
    # 拆开标记字面量：reap 自身的 /proc cmdline 永远不匹配被探测的 pid
    return marker[:len(marker) // 2] + '""' + marker[len(marker) // 2:]


def reap_state_entries(ctx, cfg_name=None):
    """杀掉 .state 台账里的残留进程并清理台账。

    防护：pid 复用（/proc cmdline 必须仍含客户端标记）、不可达节点保留记录。
    readers 记录了端口的先发一次 HTTP /shutdown。k8s 模式只保留命名空间行。
    返回处理条数。cfg_name 给定时只处理该 config 的行。
    """
    cluster = ctx["cluster"]
    entries = state_load()
    if cfg_name is not None:
        targets = [e for e in entries if e.get("cfg") == cfg_name]
        others = [e for e in entries if e.get("cfg") != cfg_name]
    else:
        targets, others = entries, []
    if cluster.get("_controller") is not None:
        keep = [e for e in targets if e.get("type") == "k8s-namespace"]
        if len(keep) != len(targets):
            log(".state: k8s mode, dropping {} stale process record(s)"
                "".format(len(targets) - len(keep)))
            state_write(others + keep)
        return 0
    if not targets:
        log(".state: no leftover process records")
        return 0
    log(".state: {} leftover process record(s); reaping ...".format(
        len(targets)))
    kept = []
    handled = 0
    for e in targets:
        ip, pid = e.get("ip"), str(e.get("pid"))
        node_name = e.get("node") or ""
        label = e.get("label") or "pid {}".format(pid)
        if not ip or not pid or pid.isdigit() is False:
            handled += 1
            continue
        try:
            node = get_node(cluster, node_name) if node_name else {"ip": ip}
        except Exception:                          # noqa: BLE001
            node = {"ip": ip}
        try:
            alive = ssh_check_output(
                ip, node,
                "kill -0 {pid} 2>/dev/null && echo ALIVE || echo DEAD".format(
                    pid=pid), quiet=True)
        except Exception as exc:                   # noqa: BLE001
            log("[WARN] .state reap: {} on {} unreachable ({}); kept".format(
                label, ip, exc))
            kept.append(e)
            continue
        if alive != "ALIVE":
            handled += 1
            continue
        try:
            marker = e.get("marker") or _DEFAULT_MARKER
            probed = ssh_check_output(
                ip, node,
                "tr '\\0' ' ' < /proc/{pid}/cmdline 2>/dev/null | "
                "grep -cF {m} || true".format(
                    pid=pid, m=_marker_probe(marker)),
                quiet=True)
        except Exception:                          # noqa: BLE001
            probed = "0"
        if probed.strip() in ("", "0"):
            log("[WARN] .state reap: pid {} on {} is not {} ; skipping kill, "
                "dropping stale record".format(
                    pid, ip, e.get("marker") or _DEFAULT_MARKER))
            handled += 1
            continue
        port, fab = e.get("port"), e.get("fabric_host")
        if port and fab:
            try:
                ssh_check_output(
                    ip, node,
                    "curl -s --noproxy '*' --connect-timeout 2 --max-time 5 "
                    "-X POST http://{fab}:{port}/shutdown || true".format(
                        fab=fab, port=port), quiet=True)
                time.sleep(2)
            except Exception:                      # noqa: BLE001
                pass
        try:
            ssh_check_output(
                ip, node,
                "kill $(pgrep -P {pid} 2>/dev/null) {pid} 2>/dev/null || true"
                .format(pid=pid), quiet=True)
            time.sleep(2)
            still = ssh_check_output(
                ip, node,
                "kill -0 {pid} 2>/dev/null && echo ALIVE || echo DEAD".format(
                    pid=pid), quiet=True)
            if still == "ALIVE":
                ssh_check_output(
                    ip, node,
                    "kill -9 $(pgrep -P {pid} 2>/dev/null) {pid} "
                    "2>/dev/null || true".format(pid=pid), quiet=True)
            log(".state reap: killed {} (pid {} on {})".format(label, pid, ip))
        except Exception as exc:                   # noqa: BLE001
            log("[WARN] .state reap: {} kill failed: {}; kept".format(
                label, exc))
            kept.append(e)
            continue
        handled += 1
    state_write(others + kept)
    log(".state reap done: {} handled, {} record(s) remaining".format(
        handled, len(state_load())))
    return handled


def reap_k8s_namespaces(ctx):
    """删除上次崩溃运行记录在 .state 里的命名空间（仅同名 controller/context）。"""
    cluster = ctx["cluster"]
    c = cluster["_controller"]
    ctx_name = c.get("_ctx", "")
    entries = state_load()
    removed = []
    for e in entries:
        if e.get("type") != "k8s-namespace":
            continue
        if e.get("controller") != c.get("ip") \
                or (e.get("context") or "") != ctx_name:
            log("[WARN] .state: k8s namespace {} belongs to controller {}/{}; "
                "kept".format(e.get("namespace"), e.get("controller"),
                              e.get("context") or "-"))
            continue
        ns = e.get("namespace")
        _, rc = controller_run(c, ["get", "namespace", ns], check=False)
        if rc != 0:
            removed.append(e)
            continue
        label, _ = controller_run(
            c, ["get", "namespace", ns, "-o",
                "jsonpath={.metadata.labels.managed-by}"], check=False)
        if label.strip() != "mcbench":
            log("[WARN] .state: namespace {} exists but is not managed by "
                "mcbench; kept".format(ns))
            continue
        log("[k8s] reaping leftover namespace {} from previous run".format(ns))
        controller_run(c, ["-n", "default", "delete", "namespace", ns,
                           "--wait=true", "--timeout=180s"], check=False)
        removed.append(e)
    if removed:
        keys = {(e.get("controller"), e.get("context") or "",
                 e.get("namespace")) for e in removed}
        kept = [e for e in state_load()
                if (e.get("controller"), e.get("context") or "",
                    e.get("namespace")) not in keys]
        state_write(kept)


def delete_run_workers(ctx):
    """run 级工作单元删除：本 run 建过的全部 pod / Deployment / ConfigMap。

    方案甲：最后成功者的清库完成之后再统一删。monitor DaemonSet 归诊断
    会话生命周期（钩子接线后由诊断收尾删除），不在此处。
    """
    cluster = ctx["cluster"]
    dry = ctx.get("dry_run", False)
    c = cluster.get("_controller")
    if c is None:
        return
    k8s = k8s_settings(cluster)
    ns = k8s["namespace"]
    for deploy in (cluster.pop("_k8s_deployments", None) or []):
        if dry:
            log("[k8s] (dry-run) would delete deployment {} (ns={})"
                .format(deploy, ns))
            continue
        log("[k8s] delete deployment {} (ns={})".format(deploy, ns))
        controller_run(c, ["-n", ns, "delete", "deployment", deploy,
                           "--ignore-not-found=true"], check=False)
    for name, node in list((cluster.get("nodes") or {}).items()):
        if node.get("kind") != "k8s-pod":
            continue
        pod = node.get("_pod")
        label = node.get("_run_label")
        if dry:
            log("[k8s] (dry-run) would delete pod {} + configmap (run={})"
                .format(pod, label))
            continue
        if pod:
            log("[k8s] delete pod {} (ns={})".format(pod, ns))
            controller_run(c, ["-n", ns, "delete", "pod", pod,
                               "--ignore-not-found=true"], check=False)
        if label:
            cm = _configmap_name(label)
            log("[k8s] delete configmap {} (ns={})".format(cm, ns))
            controller_run(c, ["-n", ns, "delete", "configmap", cm,
                               "--ignore-not-found=true"], check=False)
        cluster.get("nodes", {}).pop(name, None)


def reap_stopped_run(cluster, state_path=None):
    """外部停止（WebUI STOP）后的残留回收入口。

    k8s：残留命名空间 → 本次命名空间 → 进程台账；ssh：进程台账。
    只接受 cluster 原文（含 controller 时按 k8s 处理），运行期对象在此构造。
    """
    from moonperf.deployments import state as state_module
    from moonperf.execution import deploy_for

    if state_path:
        state_module.STATE_FILE = state_path
    if (cluster or {}).get("controller"):
        from moonperf.deployments.k8s import lifecycle as k8s_lifecycle
        cluster["_controller"] = k8s_lifecycle.build_controller(cluster)
        k8s_lifecycle.k8s_settings(cluster)
        cluster["_deploy"] = "k8s"
        ctx = {"cluster": cluster, "deploy": "k8s", "dry_run": False,
               "globals": {}}
        reap_k8s_namespaces(ctx)
        deploy_for(cluster).cleanup_on_stop(ctx)
        reap_state_entries(ctx)
        return
    cluster["_deploy"] = "ssh"
    reap_state_entries({"cluster": cluster, "deploy": "ssh",
                        "dry_run": False})
