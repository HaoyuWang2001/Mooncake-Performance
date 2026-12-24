"""C 层 · remove-keys：清库阶段的门控与执行（脚本 + 通道的机械动作）。

scope 是调用点语义，内部映射到实际 key 范围：
  pre-run / run / full → --scope full
  config-end           → --scope key-prefix
门控：预检（store 已空则跳过并返回 False）；full 范围在删除后等待 master
oplog 释放并校验。指标探针不可用时一律 fail-safe（照常执行阶段）。
"""
import json
import shlex
import socket
import time
import urllib.parse
import urllib.request

from utils import get_node, log, log_detail, ssh_check_output

from moonperf.deployments.state import state_remove_cfg

_STORE_CLEAN_TOLERANCE = 0.01
_REMOVE_SVC_PORT = 9401
_REMOVE_RELEASE_POLL_S = 2.0
_REMOVE_RELEASE_LOG_EVERY_S = 10.0

_STORE_METRICS = (
    "segment_total_capacity_bytes",
    "segment_allocated_bytes",
    "master_total_capacity_bytes",
    "master_allocated_bytes",
    "mooncake_vsegment_total_capacity_bytes",
    "mooncake_vsegment_allocated_bytes",
    "mooncake_vsegment_logical_capacity_bytes",
    "mooncake_vsegment_logical_free_bytes",
)


def run(port, ctx, workload, scope, target):
    """执行一次清库阶段；返回是否真的执行（预检跳过 → False）。

    target 键（由场景按计划构造）：
      worker   工作单元标识（节点名/pod 名）
      runner   节点侧 runner 脚本路径
      log_dir  远端日志目录
      log_name 日志名段（默认 cfg 名）
      pull_to  本地回拉目录（None=不拉）
      when     日志/时机标签（默认=scope）
    """
    cluster = ctx["cluster"]
    globals_cfg = ctx.get("globals") or {}
    cfg_name = workload["workload"]["name"]
    when = target.get("when") or scope
    cfg = (workload.get("workload") or {}).get("cfg") or {}
    engine = workload.get("engine") or cfg.get("engine") or ""
    scenario = workload.get("scenario") or cfg.get("scenario") or ""
    tag = "kvtest" if engine == "kvtest" else scenario
    if ctx.get("dry_run"):
        _stage(port, ctx, cfg_name, scope, target, tag)
        return True
    if _precheck(cluster, globals_cfg, cfg_name, when):
        return False
    res = _service_call(cluster, globals_cfg, _keyscope(scope), when)
    if res is None:
        _stage(port, ctx, cfg_name, scope, target, tag)
    if scope == "full":
        _wait_released(ctx, cluster, globals_cfg, cfg_name, when)
    return True


# ---- 阶段执行 --------------------------------------------------------------

def _keyscope(scope):
    return "key-prefix" if scope == "config-end" else "full"


def _stage(port, ctx, cfg_name, scope, target, tag=None):
    node = get_node(ctx["cluster"], target["worker"])
    log_dir = target.get("log_dir") or ""
    name = target.get("log_name") or cfg_name
    remote_log = _pod_base(
        "{}/{}.remove-keys.log".format(log_dir, name), node)
    command = "bash {} remove-keys {} --scope {}".format(
        target.get("runner", ""), remote_log, _keyscope(scope))
    label = "[{}] remove-keys".format(tag) if tag else "remove-keys"
    dry = bool(ctx.get("dry_run"))
    t0 = time.time()
    if not dry:
        log("{} running...".format(label))
    try:
        port.exec(target["worker"], command, dry_run=ctx.get("dry_run", False))
    except Exception:
        if not dry:
            log("{} done rc=1 elapsed={:.1f}s".format(
                label, time.time() - t0))
        raise
    if not dry:
        log("{} done rc=0 elapsed={:.1f}s".format(label, time.time() - t0))
    if target.get("pull_to"):
        try:
            port.pull(target["worker"], remote_log, target["pull_to"])
        except Exception as exc:                   # noqa: BLE001
            log_detail("[WARN] remove-keys log pull {}: {}".format(
                remote_log, exc))
    if not ctx.get("dry_run"):
        state_remove_cfg(cfg_name)


def _pod_base(base_noext, node):
    """k8s pod 的日志写到自己的子目录（hostPath 下 <run>/<pod>/）；ssh 平铺。"""
    if node is None or not node.get("_pod"):
        return base_noext
    head, tail = base_noext.rsplit("/", 1)
    return "{}/{}/{}".format(head, node["_pod"], tail)


# ---- 门控 ------------------------------------------------------------------

def _precheck(cluster, globals_cfg, cfg_name, when):
    """store 已空则整阶段跳过；探针不可用/开关关闭 → False（照常执行）。"""
    if not _remove_skip_when_clean(globals_cfg):
        return False
    snap = _store_usage_snapshot(cluster, globals_cfg)
    if snap is None:
        log_detail("[remove-keys] {}: pre-check skipped (master metrics "
                   "unavailable)".format(when))
        return False
    if not _store_snapshot_is_clean(snap):
        return False
    log("[remove-keys] {}: store already clean ({}); skipping remove-keys"
        .format(when, _fmt_store_snapshot(snap)))
    if cfg_name:
        state_remove_cfg(cfg_name)
    return True


def _service_call(cluster, globals_cfg, scope, when, timeout_s=120.0):
    """POST /remove 到预热服务；None → 调用方走脚本路径（legacy）。

    服务自身报 ok=false 时抛错——那是真实的阶段失败，等同脚本退出非零。"""
    if not _remove_service_enabled(cluster, globals_cfg):
        return None
    st = (cluster or {}).get("_remove_svc") or {}
    ev = st.get("event")
    if ev is None:
        log_detail("[remove-service] {}: no prewarm event (not started); "
                   "legacy path".format(when))
        return None
    if not ev.wait(max(0.0, timeout_s)):
        log("[WARN] [remove-service] {}: not ready after {:.0f}s; legacy "
            "path".format(when, timeout_s))
        return None
    if not st.get("ok"):
        log("[WARN] [remove-service] {}: unavailable ({}); legacy path"
            .format(when, st.get("error") or "unknown"))
        return None
    entry = st.get("node")
    if not entry:
        return None
    try:
        max_passes = int(__import__("os").environ.get(
            "MC_REMOVE_ALL_MAX_PASSES", "32"))
    except (TypeError, ValueError):
        max_passes = 32
    try:
        pass_delay = float(__import__("os").environ.get(
            "MC_REMOVE_ALL_PASS_DELAY", "1.0"))
    except (TypeError, ValueError):
        pass_delay = 1.0
    payload = {"scope": scope, "max_passes": max(1, max_passes),
               "pass_delay": max(0.0, pass_delay)}
    cmd = ("curl -s --noproxy '*' --max-time {} -X POST "
           "-H 'Content-Type: application/json' --data {} "
           "http://127.0.0.1:{}/remove").format(
               int(timeout_s) + 300, shlex.quote(json.dumps(payload)),
               _REMOVE_SVC_PORT)
    try:
        raw = ssh_check_output(entry["ip"], entry, cmd, quiet=True)
        result = json.loads((raw or "").strip() or "{}")
    except Exception as exc:                       # noqa: BLE001
        log("[WARN] [remove-service] {}: call failed ({}); legacy path"
            .format(when, exc))
        return None
    if not result.get("ok"):
        raise RuntimeError("remove-service {} failed: {}".format(
            when, result.get("error") or "unknown"))
    log("[remove-service] {}: cleared={} passes={} ({}s)".format(
        when, result.get("cleared"), result.get("passes"),
        result.get("elapsed_s")))
    return result


def _wait_released(ctx, cluster, globals_cfg, cfg_name, when):
    """等 master oplog 消化 remove-all 后再校验；不可用/已空 → 单次校验。"""
    timeout_s = _remove_release_timeout_s(globals_cfg)
    if timeout_s <= 0:
        return _verify_store_clean(cluster, globals_cfg, cfg_name, when)
    snap = _store_usage_snapshot(cluster, globals_cfg)
    if snap is None or _store_snapshot_is_clean(snap):
        return _verify_store_clean(cluster, globals_cfg, cfg_name, when)
    t0 = time.time()
    log("[remove-keys] {}: waiting for oplog release (timeout {}s): {}"
        .format(when, timeout_s, _fmt_store_snapshot(snap)))
    last_log = t0
    while time.time() - t0 < timeout_s:
        ctx["check_stop"]()
        time.sleep(min(_REMOVE_RELEASE_POLL_S,
                       max(0.0, timeout_s - (time.time() - t0))))
        snap = _store_usage_snapshot(cluster, globals_cfg)
        if snap is None or _store_snapshot_is_clean(snap):
            break
        now = time.time()
        if now - last_log >= _REMOVE_RELEASE_LOG_EVERY_S:
            log("[remove-keys] {}: still releasing ({:.0f}s/{:.0f}s): {}"
                .format(when, now - t0, timeout_s,
                        _fmt_store_snapshot(snap)))
            last_log = now
    if snap is not None and _store_snapshot_is_clean(snap):
        log("[remove-keys] {}: released after {:.1f}s"
            .format(when, time.time() - t0))
    return _verify_store_clean(cluster, globals_cfg, cfg_name, when)


def _verify_store_clean(cluster, globals_cfg, cfg_name, when):
    """清库后校验；探针缺失不报错；require_clean_store 时超差才抛。"""
    snap = _store_usage_snapshot(cluster, globals_cfg)
    if snap is None:
        log_detail("[verify] {}: store cleanliness check skipped "
                   "(master_metrics_url unset/unreachable)".format(when))
        return None
    nonzero = [(a, snap["seg_cap"][i] if i < len(snap["seg_cap"]) else None)
               for i, a in enumerate(snap["seg_alloc"]) if a > 0]
    detail = ", ".join(
        "seg#{}={}{}".format(
            i, _fmt_gib(a),
            "" if c is None else " ({:.0f}% of {})".format(
                (a / c * 100.0) if c else 0.0, _fmt_gib(c)))
        for i, (a, c) in enumerate(nonzero[:8]))
    msg = ("[verify] {}: store after remove allocated={} / total={} "
           "({:.1f}%), nonzero segments={}/{}".format(
               when, _fmt_gib(snap["allocated"]), _fmt_gib(snap["total"]),
               snap["pct"] * 100.0, len(nonzero), len(snap["seg_alloc"])))
    if detail:
        msg += ": " + detail
    if snap["pct"] > _STORE_CLEAN_TOLERANCE:
        if _require_clean_store(globals_cfg):
            raise RuntimeError(
                "{} — store is NOT clean after remove-keys ({:.1f}% > {:.0f}% "
                "tolerance); pipeline.require_clean_store=true. Check for "
                "leftover objects / in-flight handles before rerunning"
                "".format(msg, snap["pct"] * 100.0,
                           _STORE_CLEAN_TOLERANCE * 100.0))
        log("[WARN] " + msg + " — store not fully empty after remove-keys; "
            "set pipeline.require_clean_store=true to hard-fail instead")
    else:
        log(msg)
    return snap


# ---- store 指标（探针链与 legacy 等价；DNS 收敛为 socket，失败落 exec 兜底）----

def _store_metric_usage(vals):
    """Select matching capacity/usage gauges for the active memory tier.

    Returns (total, allocated); either may be None when its gauge is absent.
    ``allocated is None`` must never be interpreted as an empty store.

    - ``master_memory_tier_in_use`` (PR #11): 0 = vsegment carries memory
      (legacy memory-tier series are omitted); 1 = traditional memory tier.
    - Older masters without the tier gauge: prefer vsegment when it reports
      capacity, otherwise fall back to the legacy memory gauges.
    - vsegment current gauges: total_capacity_bytes + allocated_bytes;
      retired names logical_capacity_bytes / logical_free_bytes remain as a
      compatibility fallback (allocated = total - logical_free).
    """
    tier = _metric_total(vals, "master_memory_tier_in_use")
    vseg_total = _metric_total(vals, "mooncake_vsegment_total_capacity_bytes")
    if vseg_total is None:
        vseg_total = _metric_total(
            vals, "mooncake_vsegment_logical_capacity_bytes")
    vseg_alloc = _metric_total(vals, "mooncake_vsegment_allocated_bytes")
    if vseg_alloc is None:
        vseg_free = _metric_total(vals, "mooncake_vsegment_logical_free_bytes")
        if vseg_free is not None and vseg_total is not None:
            vseg_alloc = vseg_total - vseg_free

    def _legacy():
        total = _metric_total(vals, "master_total_capacity_bytes")
        if not total:
            total = _metric_total(vals, "segment_total_capacity_bytes")
        allocated = _metric_total(vals, "segment_allocated_bytes")
        if allocated is None:
            allocated = _metric_total(vals, "master_allocated_bytes")
        return total, allocated

    if tier is not None:
        if tier == 0:
            return vseg_total, vseg_alloc
        return _legacy()
    if vseg_total is not None and vseg_total > 0:
        return vseg_total, vseg_alloc
    return _legacy()


def _store_usage_snapshot(cluster, globals_cfg):
    text, source = _fetch_master_metrics_text(cluster, globals_cfg)
    if text is None:
        return None
    vals = _parse_prometheus_metrics(text)
    total, allocated = _store_metric_usage(vals)
    # Unknown usage must not be interpreted as an empty store.
    if allocated is None:
        return None
    total = total or 0.0
    return {
        "allocated": allocated,
        "total": total,
        "pct": (allocated / total) if total > 0 else 0.0,
        "seg_alloc": vals.get("segment_allocated_bytes") or [],
        "seg_cap": vals.get("segment_total_capacity_bytes") or [],
        "source": source,
    }


def _store_snapshot_is_clean(snap):
    if not snap:
        return False
    if (snap.get("total") or 0) <= 0:
        return (snap.get("allocated") or 0) <= 0
    return snap["pct"] <= _STORE_CLEAN_TOLERANCE


def _fmt_store_snapshot(snap):
    nonzero = sum(1 for a in snap["seg_alloc"] if a > 0)
    return ("allocated={} / total={} ({:.1f}%), nonzero segments={}/{}"
            .format(_fmt_gib(snap["allocated"]), _fmt_gib(snap["total"]),
                    snap["pct"] * 100.0, nonzero, len(snap["seg_alloc"])))


def _fetch_master_metrics_text(cluster, globals_cfg):
    """k8s: controller 直连 curl → master pod exec 兜底；ssh: 直连 GET →
    首节点 curl 兜底。返回 (text, source) / (None, None)。"""
    url = _master_metrics_url(globals_cfg)
    if not url:
        return None, None
    if cluster is not None and cluster.get("_controller") is not None:
        cache = cluster.setdefault("_metrics_resolved", {})
        if url not in cache:
            try:
                from moonperf.deployments import session as _session
                cache[url] = _session.resolve_k8s_addr(url, cluster)
            except Exception:
                cache[url] = url
        text = _controller_curl_get(cluster, cache[url] or url)
        source = "direct {}".format(cache[url] or url)
        if not text:
            text, _why = _probe_metrics_via_exec(cluster, url)
            source = "exec {}".format(url)
        return (text or None), (source if text else None)
    text = _http_get_text(url)
    source = url
    if text is None and cluster:
        for name in (cluster.get("nodes") or {}):
            n = get_node(cluster, name)
            try:
                text = ssh_check_output(
                    n["ip"], n, "curl -s --max-time 5 {}".format(
                        shlex.quote(url)), quiet=True)
            except Exception:                      # noqa: BLE001
                text = None
            if text:
                break
    if not text:
        return None, None
    return text, source


def _resolve_addr(value):
    """把地址里的主机名解析为 IP（socket 级；失败保留原样）。"""
    if not value:
        return value

    def one(addr):
        if "://" in addr:
            p = urllib.parse.urlsplit(addr)
            ip = _resolve_host(p.hostname)
            if not ip:
                return addr
            netloc = ip if p.port is None else "{}:{}".format(ip, p.port)
            return urllib.parse.urlunsplit(
                (p.scheme, netloc, p.path, p.query, p.fragment))
        host, _, port = addr.rpartition(":")
        if not host:
            return _resolve_host(addr) or addr
        ip = _resolve_host(host)
        if not ip:
            return addr
        return "{}:{}".format(ip, port)

    return ",".join(one(a.strip()) for a in str(value).split(","))


def _resolve_host(host):
    if not host:
        return None
    try:
        ipaddress_ip = __import__("ipaddress").ip_address(host)
        return str(ipaddress_ip)
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, None, socket.AF_INET)
        return infos[0][4][0]
    except Exception:                              # noqa: BLE001
        return None


def _controller_curl_get(cluster, url, timeout=5):
    from utils import controller_exec
    c = cluster["_controller"]
    cmd = "curl -s --max-time {}".format(int(max(1, timeout)))
    cmd += " " + shlex.quote(url)
    try:
        out, rc = controller_exec(c, cmd)
    except Exception:                              # noqa: BLE001
        return None
    return out if rc == 0 and out.strip() else None


def _probe_metrics_via_exec(cluster, url):
    """在 master pod 内 curl（exec 兜底；服务名/命名空间全部来自 URL）。"""
    from utils import controller_run
    c = cluster["_controller"]
    try:
        p = urllib.parse.urlsplit(url or "")
        host, port = p.hostname, p.port
    except Exception:                              # noqa: BLE001
        return None, "cannot parse master_metrics_url {!r}".format(url)
    if not host:
        return None, "master_metrics_url has no host"
    if port is None:
        return None, ("master_metrics_url must include the metrics port "
                      "(e.g. http://<svc>.<ns>.svc.cluster.local:<port>/metrics)")
    svc, ns = _svc_ns_from_host(host)
    if not svc:
        return None, ("cannot derive a Service name from host {!r}; the "
                      "exec fallback needs the svc DNS form "
                      "<svc>.<ns>.svc.cluster.local".format(host))
    out, rc = controller_run(
        c, ["-n", ns, "get", "endpoints", svc, "-o",
            "jsonpath={.subsets[0].addresses[0].targetRef.name}"], check=False)
    pod = (out or "").strip()
    if rc != 0 or not pod:
        return None, ("cannot find the backing pod of svc {!r} in ns {!r} "
                      "({})".format(svc, ns,
                                    (out or "").strip()[:200] or
                                    "no endpoints targetRef"))
    out, rc = controller_run(
        c, ["-n", ns, "exec", pod, "--", "curl", "-s", "--max-time", "5",
            "http://localhost:{}/metrics".format(port)], check=False)
    if rc != 0 or not out.strip():
        return None, "kubectl exec curl failed (rc={}): {}".format(
            rc, out.strip()[:200])
    return out, "kubectl exec {}/{}:{}".format(ns, pod, port)


def _svc_ns_from_host(host):
    parts = (host or "").split(".")
    if len(parts) >= 4 and parts[-1] == "local" \
            and parts[-2] == "cluster" and parts[-3] == "svc":
        return parts[0], parts[1]
    if len(parts) >= 3 and parts[-1] == "svc":
        return parts[0], parts[1]
    if len(parts) == 2:
        return parts[0], parts[1]
    return None, None


def _http_get_text(url, timeout=5):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.read().decode("utf-8", "replace")
    except Exception:                              # noqa: BLE001
        return None


def _parse_prometheus_metrics(text):
    vals = {}
    for line in (text or "").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        toks = line.split()
        if len(toks) < 2:
            continue
        name = toks[0].split("{", 1)[0]
        try:
            vals.setdefault(name, []).append(float(toks[1]))
        except ValueError:
            continue
    return vals


def _metric_total(vals, name):
    series = vals.get(name)
    if not series:
        return None
    return sum(series)


def _fmt_gib(n):
    if n is None:
        return "<unset>"
    return "{:.2f} GiB".format(n / 1024.0 ** 3)


# ---- 开关 ------------------------------------------------------------------

def _master_metrics_url(globals_cfg):
    return (globals_cfg.get("master_metrics_url") or "").strip()


def _remove_skip_when_clean(globals_cfg):
    return bool((globals_cfg.get("pipeline") or {}).get(
        "remove_skip_when_clean", True))


def _require_clean_store(globals_cfg):
    return bool((globals_cfg.get("pipeline") or {}).get(
        "require_clean_store", False))


def _remove_service_enabled(cluster, globals_cfg):
    if not cluster or cluster.get("_controller") is None:
        return False
    return bool(((globals_cfg or {}).get("k8s") or {})
                .get("remove_service", True))


def _remove_release_timeout_s(globals_cfg):
    raw = (globals_cfg.get("pipeline") or {}).get(
        "remove_release_timeout_s", 120)
    try:
        value = int(raw)
    except (TypeError, ValueError):
        value = 120
    return max(0, value)
