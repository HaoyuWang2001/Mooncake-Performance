"""k8s 部署的纯函数层：设置 / 路径 / YAML 渲染 / 诊断叶子函数（P1 抽取）。

依赖注入（`configure`）避免适配器反向 import 编排器；函数体保持原样。
编排器在模块加载时注入 log / controller_* / 常量。
"""
import os
import posixpath
import re
import shlex
import shutil
import tempfile
import time
import uuid

from moonperf.core import paths as _core_paths


def _p():
    """运行期依赖提供者（编排器）：惰性 import，避免适配器反向依赖模块加载顺序。

    调用时解析，保证测试对 `benchmark` 的 monkeypatch 生效。
    """
    import benchmark
    return benchmark


def build_controller(cluster):
    c = dict(cluster.get("controller") or {})
    if not c.get("ip"):
        raise RuntimeError("cluster.json controller.ip is required for --k8s")
    k8s = cluster.get("k8s") or {}
    c["_local"] = (c["ip"] in ("127.0.0.1", "localhost", "::1")
                   or bool(c.get("local")))
    c["_kubectl"] = c.get("kubectl") or "kubectl"
    c["_ctx"] = k8s.get("kubecontext", "") or ""
    return c

def k8s_settings(cluster):
    k8s = cluster.get("k8s") or {}
    if not k8s.get("namespace"):
        raise RuntimeError("cluster.json k8s.namespace is required for --k8s")
    if not k8s.get("image"):
        raise RuntimeError("cluster.json k8s.image is required for --k8s")
    for key in ("controller_workspace", "pod_workspace"):
        if not k8s.get(key):
            raise RuntimeError(
                "cluster.json k8s.{} is required for --k8s".format(key))
    # hostPath root for on-node log persistence (run_id/pod_name subdirs);
    # overridable per cluster, defaults to /var/lib/mooncake-bench
    k8s.setdefault("host_log_root", "/var/lib/mooncake-bench")
    return k8s


def enrich_k8s_nodes(cluster):
    """Merge cluster-level k8s settings (namespace/kubecontext) into every
    k8s-pod node (_ns/_ctx), so the transports need no cluster arg."""
    k8s = cluster.get("k8s") or {}
    ns_default = k8s.get("namespace", "default")
    ctx_default = k8s.get("kubecontext", "")
    for node in (cluster.get("nodes") or {}).values():
        if node.get("kind") == "k8s-pod":
            node["_ns"] = node.get("namespace") or ns_default
            node["_ctx"] = node.get("kubecontext") or ctx_default


def log_controller_info(controller):
    """Startup diagnostics: one line of controller identity + env echo."""
    try:
        info = _p().controller_diagnose(controller)
    except Exception as exc:                       # noqa: BLE001
        _p().log("[WARN] k8s controller info: {}".format(exc))
        return
    keep, extra = [], []
    for ln in (info or "").splitlines():
        if ln.startswith(("HOME=", "PATH=")):
            extra.append(ln)
            continue
        k, _, v = ln.partition("=")
        keep.append("{}={}".format(k, v or "<unset>"))
    _p().log("[k8s] controller: {} | {}".format(
        _p().controller_desc(controller), " | ".join(keep)))
    if extra:
        _p().log_detail("[k8s] controller env: " + " | ".join(extra))

def host_log_dir(cluster, ts):
    """Per-run hostPath directory mounted at the pod's logs/<ts> path."""
    return "{}/{}".format(k8s_settings(cluster)["host_log_root"].rstrip("/"), ts)

def k8s_run_label(ts, cfg_name):
    return re.sub(r"[^a-zA-Z0-9._-]", "-", "{}-{}".format(ts, cfg_name))

def k8s_pod_name(ts, cfg_name):
    name = "mc-{}-{}".format(ts, cfg_name).lower()
    name = re.sub(r"[^a-z0-9-]", "-", name).strip("-")
    return name[:63].strip("-")

def k8s_workspace_dirs(cluster, dry_run=False):
    k8s = k8s_settings(cluster)
    c = cluster["_controller"]
    root = k8s["controller_workspace"]
    subs = ("scripts", "data", "logs", "pods", "push-tmp", "pull-tmp")
    if dry_run:
        for sub in subs:
            _p().log("[k8s] (dry-run) would create {}/{}".format(root, sub))
        return root
    for sub in subs:
        _p().controller_mkdir(c, posixpath.join(root, sub))
    _p().log("[k8s] workspace created: {}:{} ({})".format(
        _p().controller_desc(c), root, ",".join(subs)))
    return root

def k8s_prerun(cluster, dry_run=False):
    """Run the user-maintained pre-run script on the controller (k8s only).
    File: k8s-deployment/scripts/k8s-prerun.sh — absent => silently skip.
    Non-zero rc => RuntimeError (abort the benchmark)."""
    script = _p().K8S_PRERUN
    if not os.path.isfile(script):
        return
    k8s = k8s_settings(cluster)
    c = cluster["_controller"]
    remote_path = posixpath.join(k8s["controller_workspace"],
                                 "k8s-prerun.sh")
    if dry_run:
        _p().log("[k8s] (dry-run) would run pre-run script -> {}:{}".format(
            _p().controller_desc(c), remote_path))
        return
    _p().log_detail("[k8s] pre-run upload: {} -> {}:{}".format(
        os.path.relpath(script, _p().ROOT), _p().controller_desc(c), remote_path))
    # Parallel rank+recall children share this controller workspace and both
    # install this file at startup. Uploading straight to the shared name is a
    # real race: SFTP opens with O_TRUNC, so a peer's truncate landing between
    # our write and paramiko's confirm-stat fails with
    # "size mismatch in put!  0 != N" (seen intermittently on real clusters).
    # Upload to a unique sibling name and atomically mv it into place: same
    # content, last rename wins, no truncation window on the shared path.
    tmp_dir = tempfile.mkdtemp(prefix="mc-prerun-")
    try:
        tmp_name = "k8s-prerun.sh.{}.{}".format(
            os.getpid(), uuid.uuid4().hex[:8])
        tmp_local = os.path.join(tmp_dir, tmp_name)
        shutil.copy2(script, tmp_local)
        _p().controller_put(c, [tmp_local], k8s["controller_workspace"])
        tmp_remote = posixpath.join(k8s["controller_workspace"], tmp_name)
        _out, _rc = _p().controller_exec(c, "mv -f {} {}".format(
            shlex.quote(tmp_remote), shlex.quote(remote_path)))
        if _rc != 0:
            raise RuntimeError(
                "k8s pre-run script install failed (rc={}): {}".format(
                    _rc, (_out or "").strip()[:300]))
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    _p().log("[k8s] pre-run: bash {}".format(remote_path))
    t0 = time.time()
    out, rc = _p().controller_exec(c, "bash " + remote_path)
    _p().log("[k8s] pre-run: rc={} ({:.1f}s)".format(
        rc, time.time() - t0))
    if rc != 0:
        raise RuntimeError("k8s pre-run script failed (rc={}): {}".format(
            rc, out.strip()[:400]))

def _render_pod_yaml(cluster, ts, cfg_name):
    k8s = k8s_settings(cluster)
    run_label = k8s_run_label(ts, cfg_name)
    pod = k8s_pod_name(ts, cfg_name)
    with open(_pod_template_path(cluster), "r", encoding="utf-8") as f:
        text = f.read()
    repl = {
        "{{MC_POD_NAME}}": pod,
        "{{MC_IMAGE}}": k8s["image"],
        "{{MC_NAMESPACE}}": k8s["namespace"],
        "{{MC_RUN_LABEL}}": run_label,
        "{{MC_ROLE_LABEL}}": "client-0",
        "{{MC_CONFIGMAP_NAME}}": _configmap_name(run_label),
        "{{MC_SCRIPTS_MOUNT}}": k8s["pod_workspace"] + "/scripts",
        "{{MC_WORKDIR_MOUNT}}": k8s["pod_workspace"],
        "{{MC_HOST_LOG_DIR}}": host_log_dir(cluster, ts),
        "{{MC_LOG_MOUNT}}": k8s["pod_workspace"] + "/logs/" + ts,
    }
    for key, val in repl.items():
        text = text.replace(key, val)
    if "{{MC_" in text:
        raise RuntimeError("pod template has unresolved {{MC_*}} placeholders")
    return pod, run_label, text

def _log_pod_events(controller, ns, pod):
    """Best-effort: dump the tail of `kubectl describe pod` on failure."""
    try:
        out, rc = _p().controller_run(controller, ["-n", ns, "describe", "pod", pod],
                                 check=False)
        if rc == 0 and out.strip():
            lines = out.strip().splitlines()
            _p().log("[k8s] pod {} describe (tail):\n{}".format(
                pod, "\n".join(lines[-25:])))
    except Exception:
        pass

_K8S_FATAL_WAITING = {
    "ErrImageNeverPull", "ErrImagePull", "ImagePullBackOff",
    "InvalidImageName", "CreateContainerConfigError",
    "CreateContainerError", "CrashLoopBackOff",
}

_K8S_FATAL_EVENTS = {
    "FailedScheduling", "ErrImageNeverPull", "ErrImagePull",
    "ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError",
    "CreateContainerError", "FailedCreatePodSandBox",
    # NOTE: FailedMount is deliberately NOT fatal. Mount failures are retried
    # by kubelet and are usually transient (e.g. 16 replicas mounting a
    # ConfigMap created seconds earlier -> "failed to sync configmap cache:
    # timed out"). Treating them as fatal aborted a healthy rollout
    # (kvtest_rank_smoke 20261128-1023: all 16 pods 1/1 Running 1s after the
    # false failure). A genuinely stuck mount leaves the pod in
    # ContainerCreating and is caught by the timeout path with full evidence.
}

def _k8s_pod_events(controller, ns, pod, limit=20):
    """Best-effort pod events (reason/message/count), for anomaly reporting."""
    out, rc = _p().controller_run(
        controller,
        ["-n", ns, "get", "events", "--field-selector",
         "involvedObject.name=" + pod,
         "-o", "custom-columns=REASON:.reason,MESSAGE:.message,COUNT:.count"],
        check=False)
    if rc != 0 or not out.strip():
        return []
    lines = [ln.rstrip() for ln in out.strip().splitlines() if ln.strip()]
    return lines[:limit]

def _k8s_fatal_events(events):
    fatal = []
    for ln in events:
        reason = ln.split()[0] if ln.split() else ""
        if reason in _K8S_FATAL_EVENTS:
            fatal.append(ln)
    return fatal

def _configmap_name(run_label):
    return "mc-bench-" + re.sub(r"[^a-z0-9-]", "-", run_label.lower())

def _template_path(cluster, key, filename):
    """模板路径：显式配置优先；缺省取 workspace 用户家目录（local 取
    configs/）。workspace 模式禁用指向仓库 configs/ 的显式模板。"""
    k8s = cluster.get("k8s") or {}
    raw = k8s.get(key)
    try:
        ws_user = _core_paths.workspace_user()
    except ValueError as exc:
        raise RuntimeError(str(exc))
    if raw:
        full = raw if os.path.isabs(raw) else os.path.join(
            _core_paths.ROOT, raw)
        if ws_user is not None and _core_paths.is_under_configs(full):
            raise RuntimeError(
                "workspace 模式禁止读取仓库 configs/ 模板：{}".format(raw))
        return full
    full = os.path.join(_core_paths.k8s_templates_dir(), filename)
    if not os.path.isfile(full):
        raise RuntimeError(
            "k8s 模板不存在：{}（workspace 模式只读用户家目录；先 "
            "`mc-config init` / `mc-config sync`）".format(full))
    return full


def _deployment_template_path(cluster):
    return _template_path(cluster, "deployment_template",
                          "benchmark-deployment.yaml.tpl")

def _render_deployment_yaml(cluster, ts, cfg_name, role, replicas):
    k8s = k8s_settings(cluster)
    run_label = k8s_run_label(ts, cfg_name)
    deploy = "{}-{}".format(k8s_pod_name(ts, cfg_name), role)
    with open(_deployment_template_path(cluster), "r", encoding="utf-8") as f:
        text = f.read()
    repl = {
        "{{MC_DEPLOY_NAME}}": deploy,
        "{{MC_NAMESPACE}}": k8s["namespace"],
        "{{MC_REPLICAS}}": str(replicas),
        "{{MC_RUN_LABEL}}": run_label,
        "{{MC_ROLE_LABEL}}": role,
        "{{MC_IMAGE}}": k8s["image"],
        "{{MC_CONFIGMAP_NAME}}": _configmap_name(run_label),
        "{{MC_SCRIPTS_MOUNT}}": k8s["pod_workspace"] + "/scripts",
        "{{MC_WORKDIR_MOUNT}}": k8s["pod_workspace"],
        "{{MC_HOST_LOG_DIR}}": host_log_dir(cluster, ts),
        "{{MC_LOG_MOUNT}}": k8s["pod_workspace"] + "/logs/" + ts,
    }
    for key, val in repl.items():
        text = text.replace(key, val)
    if "{{MC_" in text:
        raise RuntimeError("deployment template has unresolved "
                           "{{MC_*}} placeholders")
    return deploy, run_label, text

def _k8s_all_events(controller, ns, limit=40):
    """Namespace events (tail), sorted by time — includes pod-level reasons
    (FailedScheduling / ErrImageNeverPull / CreateContainerError) that the
    deployment describe never shows."""
    out, rc = _p().controller_run(
        controller, ["-n", ns, "get", "events",
                     "--sort-by=.lastTimestamp"], check=False)
    if rc != 0 or not out.strip():
        return []
    lines = [ln.rstrip() for ln in out.strip().splitlines() if ln.strip()]
    return lines[-limit:]

def _k8s_fatal_event_lines(events):
    """Free-text event lines carrying a fatal reason."""
    return [ln for ln in events
            if any(r in ln for r in _K8S_FATAL_EVENTS)]

def _k8s_pod_ip(controller, ns, pod):
    out, rc = _p().controller_run(
        controller, ["-n", ns, "get", "pod", pod, "-o",
                     "jsonpath={.status.podIP}"], check=False)
    ip = out.strip()
    if rc != 0 or not ip:
        raise RuntimeError("cannot resolve Pod IP for {}".format(pod))
    return ip

def _k8s_pod_host_ip(controller, ns, pod):
    """Pod 所在集群节点 IP（pod.status.hostIP，与 podIP 同权限，无需 node RBAC）。"""
    out, rc = _p().controller_run(
        controller, ["-n", ns, "get", "pod", pod, "-o",
                     "jsonpath={.status.hostIP}"], check=False)
    ip = out.strip()
    if rc != 0 or not ip:
        return ""
    return ip

def _monitor_template_path(cluster):
    return _template_path(cluster, "monitor_template",
                          "monitor-daemonset.yaml.tpl")

def _render_monitor_daemonset_yaml(cluster, ts, cfg_name):
    k8s = k8s_settings(cluster)
    run_label = k8s_run_label(ts, cfg_name)
    name = (k8s_pod_name(ts, cfg_name) + "-monitor")[:63].strip("-")
    with open(_monitor_template_path(cluster), "r", encoding="utf-8") as f:
        text = f.read()
    repl = {
        "{{MC_MONITOR_NAME}}": name,
        "{{MC_NAMESPACE}}": k8s["namespace"],
        "{{MC_RUN_LABEL}}": run_label,
        "{{MC_IMAGE}}": k8s["image"],
        "{{MC_HOST_LOG_DIR}}": host_log_dir(cluster, ts),
        "{{MC_LOG_MOUNT}}": k8s["pod_workspace"] + "/logs/" + ts,
    }
    for key, val in repl.items():
        text = text.replace(key, val)
    if "{{MC_" in text:
        raise RuntimeError("monitor DaemonSet template has unresolved "
                           "{{MC_*}} placeholders")
    return name, run_label, text

def _pod_template_path(cluster):
    return _template_path(cluster, "template", "benchmark-pod.yaml.tpl")

