"""部署维度 · run 级会话数据：远端解释器与 env 会话键。

``build_cluster_session`` 是 env.sh / k8s ConfigMap 的 SETUP_* 与 ORCH_*
来源（benchmark.py 同逻辑副本）；地址解析把 k8s Service DNS 落成 IP
（真机/ssh 通常已是 IP，解析失败保留原样并 WARN）。本模块不得出现
引擎/场景变体名（架构普查）。
"""
import ipaddress
import re
import socket
import subprocess
import urllib.parse

from utils import controller_run, log, log_detail, parse_size_bytes


def resolve_venv(cluster, globals_cfg):
    """Resolve the server-side Python interpreter for the benchmark client.

    Preferred form: cluster.json carries named venvs and global.json selects
    one by name (empty name with exactly one entry auto-selects it; an unknown
    name fails loudly listing the available ones). Legacy form (a bare string
    cluster.json "venv") is still accepted unchanged.
    """
    venvs = cluster.get("venvs") or {}
    name = str(globals_cfg.get("venv", "") or "")
    if isinstance(venvs, dict) and venvs:
        if name:
            if name not in venvs:
                raise RuntimeError(
                    "global.json venv={!r} not found in cluster.json venvs; "
                    "available: {}".format(name, ", ".join(sorted(venvs))))
            return venvs[name]
        if len(venvs) == 1:
            return next(iter(venvs.values()))
        raise RuntimeError(
            "global.json venv is empty but cluster.json venvs has {} entries; "
            "pick one of: {}".format(len(venvs), ", ".join(sorted(venvs))))
    legacy = cluster.get("venv", "")
    if legacy:
        return legacy  # legacy bare-string form, kept for old cluster.json
    return ""


def build_cluster_session(cluster, globals_cfg, remote_dir):
    """env 会话键：SETUP_*（客户端 setup 参数）+ ORCH_*（编排器传输）。"""
    master_type = globals_cfg.get("master_type", "") or ""
    ub_device = str(globals_cfg.get("protocol", {}).get("ub", {}).get(
        "device", "") or "")
    if ub_device.strip().lower() == "auto":
        ub_device = ""
    session = {
        "SETUP_MASTER_TYPE": master_type,
        "SETUP_UB_DEVICE": ub_device,
        "ORCH_VENV": resolve_venv(cluster, globals_cfg),
        "SETUP_LOCAL_BUFFER_SIZE": str(parse_size_bytes(
            globals_cfg.get("local_buffer_size", 8589934592))),
        "SETUP_TENANT_ID": globals_cfg.get("tenant_id", "default"),
        "SETUP_RANDOM_SEED": str(globals_cfg.get("random_seed", 42)),
        "BENCH_REMOTE_DATA_DIR": globals_cfg.get(
            "remote_data_dir", remote_dir + "/data"),
        # NOTE: MC_GLOBAL_SEGMENT_SIZE / MC_YLT_LOG_* / MC_HIFREQ_LOG_SAMPLE_RATE
        # ownership moved to scripts/env.mooncake.sh (hand-editable panel,
        # sourced by the runner scripts after env.sh).
    }
    if master_type == "etcd":
        # etcd mode: only the etcd URI is exported; the client passes it to
        # both setup params. master_addr/metadata_server (if set) are dormant.
        session["SETUP_ETCD_ENDPOINTS"] = resolve_k8s_addr(
            globals_cfg.get("etcd_endpoints", ""), cluster)
    else:
        # http mode: only rpc master + http metadata are exported
        session["SETUP_MASTER_ADDR"] = resolve_k8s_addr(
            globals_cfg.get("master_addr", ""), cluster)
        session["SETUP_METADATA_SERVER"] = resolve_k8s_addr(
            globals_cfg.get("metadata_server", ""), cluster)
        # the SAME etcd (when configured) still serves the pipeline
        # rendezvous (reader registration / writer discovery) — the client
        # consumes it independently of the master connection mode
        if (globals_cfg.get("etcd_endpoints", "") or "").strip():
            session["SETUP_ETCD_ENDPOINTS"] = resolve_k8s_addr(
                globals_cfg.get("etcd_endpoints", ""), cluster)
    return session


def resolve_k8s_addr(value, cluster):
    """Resolve every hostname inside an address value to an IP. Accepted
    forms: bare host / host:port / http://host[:port]/path / comma-separated
    etcd endpoint list. Unresolvable parts are kept as-is with a [WARN]."""
    if not value:
        return value

    def resolve_one(addr):
        if "://" in addr:
            p = urllib.parse.urlsplit(addr)
            host, port = p.hostname, p.port
            ip = _resolve_host(host, cluster)
            if not ip:
                log("[WARN] k8s dns: cannot resolve {}, kept as-is".format(host))
                return addr
            netloc = ip if port is None else "{}:{}".format(ip, port)
            return urllib.parse.urlunsplit(
                (p.scheme, netloc, p.path, p.query, p.fragment))
        host, _, port = addr.rpartition(":")
        if not host:          # bare host (no port)
            ip = _resolve_host(addr, cluster)
            if not ip:
                log("[WARN] k8s dns: cannot resolve {}, kept as-is".format(addr))
                return addr
            return ip
        ip = _resolve_host(host, cluster)
        if not ip:
            log("[WARN] k8s dns: cannot resolve {}, kept as-is".format(host))
            return addr
        return "{}:{}".format(ip, port)

    return ",".join(resolve_one(a.strip()) for a in str(value).split(","))


def _resolve_host(host, cluster):
    """Resolve one hostname to an IP. Order: already an IP -> kubectl svc
    (for k8s Service DNS forms) -> getaddrinfo -> None (keep original)."""
    if not host:
        return None
    try:
        ipaddress.ip_address(host)
        return host          # already an IP
    except ValueError:
        pass
    cache = cluster.setdefault("_dns_cache", {}) if cluster is not None else {}
    if host in cache:
        log_detail("[k8s] dns: {} -> {} (cached)".format(host, cache[host]))
        return cache[host]
    svc, ns = _svc_ns_from_host(host)
    if svc:
        k8s = cluster.get("k8s") or {}
        ip = _resolve_k8s_svc(svc, ns, k8s.get("kubecontext", ""),
                              cluster.get("_controller"))
        if ip:
            cache[host] = ip
            log("[k8s] dns: {} -> {} (kubectl svc {})".format(host, ip, svc))
            return ip
    try:
        infos = socket.getaddrinfo(host, None, socket.AF_INET)
        ip = infos[0][4][0]
        cache[host] = ip
        log("[k8s] dns: {} -> {} (resolver)".format(host, ip))
        return ip
    except Exception:                              # noqa: BLE001
        return None


def _svc_ns_from_host(host):
    """Parse a k8s Service DNS name -> (svc, ns), else (None, None).

    Accepted forms: <svc>.<ns>.svc.cluster.local / <svc>.<ns>.svc /
    <svc>.<ns> (2-part names are ambiguous; callers try svc.ns first)."""
    parts = (host or "").split(".")
    if len(parts) >= 4 and parts[-1] == "local" \
            and parts[-2] == "cluster" and parts[-3] == "svc":
        return parts[0], parts[1]
    if len(parts) >= 3 and parts[-1] == "svc":
        return parts[0], parts[1]
    if len(parts) == 2:
        return parts[0], parts[1]
    return None, None


def _resolve_k8s_svc(svc, ns, ctx, controller=None):
    """Resolve a k8s Service DNS name to its ClusterIP via kubectl (works
    even when the orchestrator cannot reach cluster DNS). Headless services
    (no ClusterIP) fall back to the first endpoint IP. -> ip or None."""
    def _get(kind, args):
        if controller is not None:
            out, rc = controller_run(controller, ["-n", ns] + args,
                                     check=False)
        else:
            base = ["kubectl"]
            if ctx:
                base += ["--context", ctx]
            try:
                r = subprocess.run(base + ["-n", ns] + args,
                                   capture_output=True, text=True, timeout=15)
                out = (r.stdout or "") + (r.stderr or "")
                rc = r.returncode
            except Exception as exc:                # noqa: BLE001
                out, rc = str(exc), 1
        if rc != 0:
            log("[WARN] k8s dns: kubectl -n {} get {} {} failed (rc={}): {}"
                "".format(ns, kind, svc, rc, out.strip()[:400]))
            return None
        if out.strip() == "None":
            return "None"
        ip = _first_ip(out)
        if not ip and out.strip():
            log("[WARN] k8s dns: kubectl -n {} get {} {} returned non-IP "
                "output: {}".format(ns, kind, svc, out.strip()[:400]))
        return ip

    out = _get("svc", ["get", "svc", svc, "-o",
                       "jsonpath={.spec.clusterIP}"])
    if out and out != "None":
        return out
    out = _get("endpoints", ["get", "endpoints", svc, "-o",
                             "jsonpath={.subsets[0].addresses[0].ip}"])
    if out and out != "None":
        return out
    return None


def _first_ip(text):
    """Extract the first valid IP from kubectl output (may contain warnings)."""
    for cand in re.findall(r"[0-9A-Fa-f:.]+", text or ""):
        cand = cand.strip(".")
        try:
            ipaddress.ip_address(cand)
            return cand
        except ValueError:
            continue
    return None
