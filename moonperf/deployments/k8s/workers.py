"""部署维度 · k8s 工作单元物化：ConfigMap / 单 pod / per-role Deployment
及就绪等待（自 legacy 下沉；行为与 benchmark.py 现役实现一致）。"""
import os
import posixpath
import shutil
import tempfile
import time

from utils import (
    controller_desc, controller_put, controller_run, kubectl_prefix, log,
    log_agg, log_detail)

from ..envgen import build_k8s_env_content
from ..payloads import CONFIGMAP_FILES, env_mooncake_path, trace_tree_payload
from ..state import state_append
from .lifecycle import (
    _K8S_FATAL_EVENTS, _K8S_FATAL_WAITING, _configmap_name,
    _deployment_template_path, _k8s_all_events, _k8s_fatal_event_lines,
    _k8s_fatal_events, _k8s_pod_events, _k8s_pod_host_ip, _log_pod_events,
    _pod_template_path, _render_deployment_yaml, _render_pod_yaml,
    k8s_run_label, k8s_settings)

_K8S_DEPLOYMENT_TIMEOUT_S = 60


def ensure_configmap(cluster, ts, cfg_name, scenario_params,
                     cluster_session, dry_run=False):
    """把脚本 stage 到 controller 并建 per-config ConfigMap（pod 只读挂载）。"""
    if cluster.get("_controller") is None:
        return None
    k8s = k8s_settings(cluster)
    c = cluster["_controller"]
    run_label = k8s_run_label(ts, cfg_name)
    cm_name = _configmap_name(run_label)
    if dry_run:
        log("[k8s] (dry-run) would create configmap {} (run={})"
            .format(cm_name, run_label))
        return cm_name
    env_content = build_k8s_env_content(scenario_params, cluster_session)
    stage_remote = posixpath.join(
        k8s["controller_workspace"], "scripts", run_label)
    local_stage = tempfile.mkdtemp(prefix="mc-cm-")
    try:
        files = list(CONFIGMAP_FILES)
        files.extend(trace_tree_payload()[1])
        mooncake_env = env_mooncake_path()
        for fname, src_dir in files:
            if src_dir:
                shutil.copy(os.path.join(src_dir, fname),
                            os.path.join(local_stage, fname))
        with open(os.path.join(local_stage, "env.sh"), "w",
                  encoding="utf-8", newline="\n") as f:
            f.write(env_content)
        if os.path.exists(mooncake_env):
            shutil.copy(mooncake_env, os.path.join(local_stage,
                                                   "env.mooncake.sh"))
        staged = sorted(os.listdir(local_stage))
        log("[k8s] upload scripts {} files (run={}) -> {}:{}".format(
            len(staged), run_label, controller_desc(c), stage_remote))
        for fname in staged:
            log_detail("[k8s]   + {}".format(fname))
        controller_put(c, [os.path.join(local_stage, f)
                           for f in staged], stage_remote)
    finally:
        shutil.rmtree(local_stage, ignore_errors=True)
    ns = k8s["namespace"]
    controller_run(c, ["-n", ns, "delete", "configmap", cm_name,
                       "--ignore-not-found=true"], check=False)
    out, rc = controller_run(
        c, ["-n", ns, "create", "configmap", cm_name,
            "--from-file=" + stage_remote], check=False)
    if rc != 0:
        raise RuntimeError("kubectl create configmap {} failed: {}"
                           "".format(cm_name, out.strip()[:400]))
    log("[k8s] configmap {} created *{}".format(cm_name, len(staged)))
    log_detail("[k8s] configmap {} keys: {}".format(cm_name,
                                                    ",".join(staged)))
    return cm_name


def ensure_pod(cluster, ts, cfg_name, dry_run=False):
    """建 per-config 单客户端 pod、注册运行时节点并等就绪。返回 pod 名。"""
    k8s = k8s_settings(cluster)
    c = cluster["_controller"]
    ns = k8s["namespace"]
    pod, run_label, yaml_text = _render_pod_yaml(cluster, ts, cfg_name)
    cm_name = _configmap_name(run_label)
    role = "client-0"
    mounts_line = ("configmap {} -> {} (ro); emptyDir -> {}".format(
        cm_name, k8s["pod_workspace"] + "/scripts", k8s["pod_workspace"]))
    if dry_run:
        log("[k8s] (dry-run) would create pod {} in ns {} (image {})"
            .format(pod, ns, k8s["image"]))
        log("[k8s] (dry-run) mounts: {}".format(mounts_line))
        ip = "10.0.0.0"
    else:
        t0 = time.time()
        local_dir = tempfile.mkdtemp(prefix="mc-pod-")
        local_yaml = os.path.join(local_dir, pod + ".yaml")
        try:
            with open(local_yaml, "w", encoding="utf-8", newline="\n") as f:
                f.write(yaml_text)
            yaml_dir = posixpath.join(k8s["controller_workspace"], "pods")
            controller_put(c, [local_yaml], yaml_dir)
            remote_yaml = posixpath.join(yaml_dir, pod + ".yaml")
            log_detail("[k8s] pod manifest: template={} -> {}:{}".format(
                os.path.relpath(_pod_template_path(cluster), "/"),
                controller_desc(c), remote_yaml))
            log("[k8s] pod {} create: ns={} image={} labels={{run={}, role={}}}"
                .format(pod, ns, k8s["image"], run_label, role))
            log("[k8s] pod mounts: {}".format(mounts_line))
            out, rc = controller_run(
                c, ["-n", ns, "apply", "-f", remote_yaml], check=False)
            if rc != 0:
                raise RuntimeError("kubectl apply failed for {}: {}"
                                   .format(pod, out.strip()[:400]))
        finally:
            shutil.rmtree(local_dir, ignore_errors=True)
        ip, k8s_node = wait_pod_ready(cluster, pod)
        log("[k8s] pod {} ready (ns={}, ip={}, node={}, {:.1f}s)".format(
            pod, ns, ip, k8s_node or "?", time.time() - t0))
    host_ip = "" if dry_run else _k8s_pod_host_ip(c, ns, pod)
    node = {"kind": "k8s-pod", "_pod": pod, "_ns": ns,
            "_ctx": c.get("_ctx", ""), "_controller": c,
            "_controller_workspace": k8s["controller_workspace"],
            "_run_label": run_label, "_role": "client-0",
            "ip": ip, "fabric_ip": ip, "host_ip": host_ip}
    cluster.setdefault("nodes", {})[pod] = node
    return pod


def ensure_deployment(cluster, ts, cfg_name, role, replicas, dry_run=False):
    """建 per-role Deployment（pod=进程）并等 rollout。返回 (deploy, run_label)。"""
    k8s = k8s_settings(cluster)
    c = cluster["_controller"]
    ns = k8s["namespace"]
    deploy, run_label, yaml_text = _render_deployment_yaml(
        cluster, ts, cfg_name, role, replicas)
    cluster.setdefault("_k8s_deployments", []).append(deploy)
    if dry_run:
        log("[k8s] (dry-run) would create deployment {} (role={}, "
            "replicas={}, ns={})".format(deploy, role, replicas, ns))
        return deploy, run_label
    local_dir = tempfile.mkdtemp(prefix="mc-deploy-")
    local_yaml = os.path.join(local_dir, deploy + ".yaml")
    try:
        with open(local_yaml, "w", encoding="utf-8", newline="\n") as f:
            f.write(yaml_text)
        yaml_dir = posixpath.join(k8s["controller_workspace"], "pods")
        controller_put(c, [local_yaml], yaml_dir)
        remote_yaml = posixpath.join(yaml_dir, deploy + ".yaml")
        log_detail("[k8s] deployment manifest: template={} -> {}:{}".format(
            os.path.relpath(_deployment_template_path(cluster), "/"),
            controller_desc(c), remote_yaml))
        log("[k8s] deployment {} create: role={} replicas={}".format(
            deploy, role, replicas))
        out, rc = controller_run(
            c, ["-n", ns, "apply", "-f", remote_yaml], check=False)
        if rc != 0:
            raise RuntimeError("kubectl apply failed for deployment {}: {}"
                               .format(deploy, out.strip()[:400]))
    finally:
        shutil.rmtree(local_dir, ignore_errors=True)
    t0 = time.time()
    wait_deployment_ready(cluster, deploy, run_label)
    log("[k8s] deployment {} ready (role={}, replicas={}, {:.1f}s)".format(
        deploy, role, replicas, time.time() - t0))
    return deploy, run_label


def wait_pod_ready(cluster, pod, timeout=60, poll=3.0):
    """轮询 pod 就绪；致命原因/事件快速失败。返回 (podIP, nodeName)。"""
    k8s = k8s_settings(cluster)
    c = cluster["_controller"]
    ns = k8s["namespace"]
    deadline = time.time() + timeout
    phase = "?"
    while True:
        out, _ = controller_run(
            c, ["-n", ns, "get", "pod", pod, "-o",
                "jsonpath={.status.phase}"], check=False)
        phase = out.strip() or phase
        out, _ = controller_run(
            c, ["-n", ns, "get", "pod", pod, "-o",
                "jsonpath={.status.conditions[?(@.type=='Ready')].status}"],
            check=False)
        if out.strip() == "True":
            ipout, rc = controller_run(
                c, ["-n", ns, "get", "pod", pod, "-o",
                    "jsonpath={.status.podIP}"], check=False)
            ip = ipout.strip()
            if rc == 0 and ip:
                nodeout, _ = controller_run(
                    c, ["-n", ns, "get", "pod", pod, "-o",
                        "jsonpath={.spec.nodeName}"], check=False)
                return ip, nodeout.strip()
        reasons, _ = controller_run(
            c, ["-n", ns, "get", "pod", pod, "-o",
                "jsonpath={.status.containerStatuses[*].state.waiting.reason}"],
            check=False)
        waiting = [r for r in reasons.split() if r in _K8S_FATAL_WAITING]
        events = _k8s_pod_events(c, ns, pod)
        fatal_events = _k8s_fatal_events(events)
        if waiting or fatal_events:
            if events:
                log("[k8s] pod {} events:\n{}".format(pod,
                                                      "\n".join(events)))
            _log_pod_events(c, ns, pod)
            reason = waiting[0] if waiting else fatal_events[0].split()[0]
            detail = fatal_events[0] if fatal_events else ""
            raise RuntimeError(
                "pod {} failed to start (phase={}, reason={}){}".format(
                    pod, phase, reason, (": " + detail) if detail else ""))
        if time.time() >= deadline:
            if events:
                log("[k8s] pod {} events:\n{}".format(pod,
                                                      "\n".join(events)))
            _log_pod_events(c, ns, pod)
            raise RuntimeError(
                "pod {} not Ready in {}s (phase={})".format(
                    pod, int(timeout), phase))
        time.sleep(poll)


def wait_deployment_ready(cluster, deploy, run_label, timeout=None, poll=3.0):
    """轮询 Deployment rollout；致命 pod 状态/事件快速失败并 dump 证据。"""
    if timeout is None:
        timeout = _K8S_DEPLOYMENT_TIMEOUT_S
    c = cluster["_controller"]
    ns = k8s_settings(cluster)["namespace"]
    deadline = time.time() + timeout
    avail, want = 0, 0
    while True:
        out, _ = controller_run(
            c, ["-n", ns, "get", "deployment", deploy, "-o",
                "jsonpath={.status.availableReplicas}"], check=False)
        try:
            avail = int(out.strip() or 0)
        except ValueError:
            avail = 0
        out, _ = controller_run(
            c, ["-n", ns, "get", "deployment", deploy, "-o",
                "jsonpath={.spec.replicas}"], check=False)
        try:
            want = int(out.strip() or 0)
        except ValueError:
            want = 0
        if want and avail >= want:
            return
        states, _ = controller_run(
            c, ["-n", ns, "get", "pods", "-l", "run=" + run_label, "-o",
                "jsonpath={range .items[*]}{.metadata.name}{' '}"
                "{.status.phase}{' '}"
                "{range .status.containerStatuses[*]}"
                "{.state.waiting.reason}{' '}{end}{'\\n'}{end}"], check=False)
        fatal = []
        for line in states.splitlines():
            toks = line.split()
            if any(t in _K8S_FATAL_WAITING for t in toks):
                fatal.append(line.strip())
        events = _k8s_all_events(c, ns)
        fatal_events = _k8s_fatal_event_lines(events)
        if fatal or fatal_events:
            _deployment_diag(c, ns, run_label, deploy)
            reason = ""
            if fatal:
                reason = next((t for t in fatal[0].split()
                               if t in _K8S_FATAL_WAITING), "")
            if not reason and fatal_events:
                reason = next((r for r in _K8S_FATAL_EVENTS
                               if r in fatal_events[0]), "")
            raise RuntimeError(
                "deployment {}: pods failed to start (reason={}; evidence "
                "above)".format(deploy, reason or "unknown"))
        if time.time() >= deadline:
            _deployment_diag(c, ns, run_label, deploy)
            raise RuntimeError(
                "deployment {} not ready in {}s ({}/{} replicas available; "
                "evidence above)".format(deploy, int(timeout), avail, want))
        time.sleep(poll)


def _deployment_diag(controller, ns, run_label, deploy):
    """失败证据三件套：pod 列表、命名空间事件、deployment describe 尾。"""
    view = " ".join(kubectl_prefix({"_ctx": controller.get("_ctx", ""),
                                    "_ns": ns}))
    log("[k8s] diagnose pods:   {}".format(view + " get pods -o wide"))
    out, rc = controller_run(
        controller, ["-n", ns, "get", "pods", "-l", "run=" + run_label,
                     "-o", "wide"], check=False)
    if rc == 0 and out.strip():
        log("[k8s] pods (run={}):\n{}".format(run_label, out.strip()))
    log("[k8s] diagnose events: {}".format(
        view + " get events --sort-by=.lastTimestamp"))
    events = _k8s_all_events(controller, ns)
    if events:
        log("[k8s] namespace events (tail):\n{}".format("\n".join(events)))
    _log_deployment_events(controller, ns, deploy)


def _log_deployment_events(controller, ns, deploy):
    try:
        out, rc = controller_run(
            controller, ["-n", ns, "describe", "deployment", deploy],
            check=False)
        if rc == 0 and out.strip():
            lines = out.strip().splitlines()
            log("[k8s] deployment {} describe (tail):\n{}".format(
                deploy, "\n".join(lines[-25:])))
    except Exception:                              # noqa: BLE001
        pass


def deployment_pods(cluster, run_label, role, dry_run=False):
    """按 label 列出某个角色 Deployment 的 pod 名（名字排序）。"""
    if dry_run:
        return []
    c = cluster["_controller"]
    ns = k8s_settings(cluster)["namespace"]
    out, rc = controller_run(
        c, ["-n", ns, "get", "pods", "-l",
            "run={},role={}".format(run_label, role),
            "-o", "jsonpath={.items[*].metadata.name}"], check=False)
    if rc != 0:
        raise RuntimeError(
            "cannot list pods (run={}, role={}): {}".format(
                run_label, role, out.strip()[:200]))
    return sorted(p for p in out.split() if p)


def register_pod(cluster, pod, role, run_label, dry_run=False):
    """把 Deployment 的 pod 注册为运行时节点（ip/fabric/host_ip 现场取值）。"""
    k8s = k8s_settings(cluster)
    c = cluster["_controller"]
    ns = k8s["namespace"]
    if dry_run:
        ip, k8s_node = "10.0.0.0", ""
    else:
        ip, k8s_node = wait_pod_ready(cluster, pod)
    host_ip = "" if dry_run else _k8s_pod_host_ip(c, ns, pod)
    cluster.setdefault("nodes", {})[pod] = {
        "kind": "k8s-pod", "_pod": pod, "_ns": ns,
        "_ctx": c.get("_ctx", ""), "_controller": c,
        "_controller_workspace": k8s["controller_workspace"],
        "_run_label": run_label, "_role": role,
        "ip": ip, "fabric_ip": ip, "host_ip": host_ip}
    if not dry_run:
        log_agg("k8s.pods", "[k8s] pod {} ready (role={}, ns={}, ip={}, "
                "node={})".format(pod, role, ns, ip, k8s_node or "?"))
    return pod
