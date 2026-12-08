#!/usr/bin/env python3
"""prof_core — 性能诊断矩阵核心（编排层，不采样）。

由 benchmark.py 调用（--profile / 默认 <mode-dir>/profile.json）：
  load_matrix()          解析矩阵（enabled 过滤 + 默认值合并）
  start_profiling()      场景启动：逐节点探测工具 -> spdiag status 探测
                         （not running->start / is running->restart）-> perf/bpftrace nohup 后台（pid 记入 .state 台账，
                         marker 记录预期 cmdline，reap 防误杀按 marker 校验）
  stop_and_collect()     场景结束：SIGINT 停采样（perf 优雅落盘）->
                         spdiag show -> scp 收集至 outputs/<ts>/profiling/
                         <节点>/ -> 清台账。逐文件 collected 行走 log_agg：
                         console 折叠为一条结构化汇总，benchmark.log 全量
                         保留，失败 [WARN] 立即完整上屏
  extract_outliers()     RESULT 行 > threshold 的异常值清单（时刻/key/时延）
  slice_window()         异常时刻 ±window 的文本数据源切片（按行内
                         HH:MM:SS 时间戳过滤；perf.data 建议真机用
                         `perf script --time` 原生切片）

手动 CLI 见 profiling/profiling.py。所有故障仅 [WARN]，绝不影响测试主路径。
采样命令（perf/bpftrace）默认加 `sudo -n` 前缀（profile 逐工具可关，"sudo": false）；
sudo 运行产生的 root 属主产物在收集前自动 chown 回 ssh 用户；spdiag 节点级全局生效。
"""
import json
import os
import re
import shlex
import sys
import time

if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils import (flush_agg, get_node, log, log_agg, log_detail,  # noqa: E402
                   scp_pull, scp_push, ssh_check_output)

try:
    import spdiag_tree as spdiag_tree_mod
except ImportError:  # spdiag_tree.py missing -> text-tree generation off
    spdiag_tree_mod = None

BT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bt")
MON_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scripts")
SPDIAG_TREES_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                "configs", "_spdiag_trees")

TOOL_DEFAULTS = {
    "spdiag": {"enabled": False, "bin": "spdiag", "sudo": False,
               "start_delay_s": 60},
    "perf": {"enabled": False, "bin": "perf", "sudo": True,
             "freq": 99, "callgraph": "fp", "output": "perf.data"},
    "runqlat": {"enabled": False, "bin": "bpftrace", "sudo": True,
                "interval_s": 10},
    "offcputime": {"enabled": False, "bin": "bpftrace", "sudo": True,
                   "min_block_us": 1000},
    # node/process memory sampler (leak observation); on by default. The
    # script prefers `numastat -m` but falls back to /sys node meminfo, so the
    # presence probe is bash (a minimal image without numactl still works).
    "mem": {"enabled": True, "bin": "bash", "sudo": False,
            "interval_s": 1, "proc_pattern": "mooncake_benchmark_client",
            "leak_growth_pct": 30, "leak_min_mb": 200},
    # UBPU port traffic via mdcli; opt-in (only specific nodes ship mdcli —
    # prof_core probes it and silently skips the rest). host_tool=True: the
    # binary lives on the NODE, never in the benchmark image, so a monitor
    # DaemonSet pseudo-node probes/calls it through _host_exec (nsenter/chroot).
    "urma": {"enabled": False, "bin": "mdcli", "sudo": False, "host_tool": True,
             "slot": 2, "ubpus": [0, 1], "interval_s": 1,
             "bytes_per_flit": 20},
}

# artifacts each monitor tool writes into the remote profiling dir; the
# report reduce reads these CSVs (monitor.config.json carries tool params)
MONITOR_ARTIFACTS = {
    "mem": ["mem.host.csv", "mem.proc.csv", "mem.err.log"],
    "urma": ["urma.flits.csv", "urma.err.log"],
}
MONITOR_CONFIG_FILE = "monitor.config.json"


def load_matrix(path):
    """Load the profiling matrix; missing file -> None (profiling off)."""
    if not path or not os.path.isfile(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    tools = {}
    for name, defaults in TOOL_DEFAULTS.items():
        cfg = dict(defaults)
        cfg.update(raw.get("tools", {}).get(name, {}) or {})
        tools[name] = cfg
    if not any(c.get("enabled") for c in tools.values()):
        return None
    return {
        "tools": tools,
        "nodes": raw.get("nodes", "auto"),
        "trigger": raw.get("trigger", "whole_run"),
        "start_parallelism": max(1, int(raw.get("start_parallelism", 128))),
        "outliers": {"threshold_ms": 1.0, "window_ms": 200, "auto": True,
                     **(raw.get("outliers") or {})},
    }


def _run(ip, node, cmd, quiet=True):
    return ssh_check_output(ip, node, cmd, quiet=quiet)


def _bin(tool_cfg):
    prefix = "sudo -n " if tool_cfg.get("sudo") else ""
    return prefix + tool_cfg.get("bin", "")


def _profiling_nodes(cluster, matrix, involved_nodes):
    spec = matrix.get("nodes", "auto")
    if spec == "auto":
        return list(involved_nodes)
    names = spec if isinstance(spec, list) else [spec]
    known = cluster.get("nodes") or {}

    def _matches(name):
        if name in names:
            return True
        n = known.get(name) or {}
        return any(want in (name, n.get("ip"), n.get("host_ip"),
                            n.get("_node_name"))
                   for want in names)

    picked = [name for name in known if _matches(name)]
    return picked or list(involved_nodes)


def _ledger_row(ip, node_name, pid, label, marker, cfg_name):
    return {"ip": ip, "node": node_name, "port": None, "fabric_host": None,
            "pid": pid, "label": "profiling {}".format(label),
            "marker": marker, "cfg": cfg_name,
            "ts": time.strftime("%Y-%m-%d %H:%M:%S")}


def _start_spdiag(ip, node, config, node_name):
    """Retry spdiag only; never duplicate PID-based sampler launches.

    A failed remote command may already have created SHM. On retry, an
    existing SHM counts as success rather than restarting and clearing it.
    """
    retries = max(0, int(config.get("start_retries", 2)))
    delay = max(0.0, float(config.get("retry_delay_s", 1)))
    action_attempted = False
    for attempt in range(retries + 1):
        try:
            status = _run(ip, node, "{} status 2>/dev/null || true".format(_bin(config)))
            if "not running" in status:
                sub = "start"
            elif "is running" in status:
                if action_attempted:
                    log("[profile] spdiag running after retry on {}".format(node_name))
                    return
                sub = "restart"
            else:
                raise RuntimeError("unrecognized spdiag status: {!r}".format(status.strip()[:120]))
            action_attempted = True
            out = _run(ip, node, "{} {}".format(_bin(config), sub))
            log("[profile] spdiag {} on {} (status: {}; {})".format(
                sub, node_name, status.strip() or "?", out or "ok"))
            return
        except Exception as exc:
            if attempt >= retries:
                raise
            log("[WARN] [profile] spdiag on {}: {}; retry {}/{}".format(
                node_name, exc, attempt + 1, retries))
            time.sleep(delay)


def start_profiling(cluster, matrix, involved_nodes, cfg_name, remote_out_dir,
                    epoch_base=None, spdiag_nodes=None, defer_spdiag=False):
    """Start every enabled tool on every profiling node. Returns the session
    dict (or None when nothing could start). Per-tool failures are isolated:
    one broken tool only skips itself ([WARN]) and never aborts the rest.

    epoch_base: orchestrator clock (epoch seconds) at sampler start. When
    given, the mem/urma samplers stamp samples as
    ``epoch_base + (node_clock_now - node_clock_at_start)`` — i.e. in the
    ORCHESTRATOR clock domain, which is the domain of the kvtest stats
    (t0/t1 from /start). Node/orchestrator clock skew (minutes!) then no
    longer shifts every sample outside the report time window. Python
    scenarios keep node-absolute timestamps (their stats are node-clock
    based), so they pass None."""
    deferred = None
    if defer_spdiag and (matrix.get("tools", {}).get("spdiag") or {}).get("enabled"):
        import math
        delay = float(matrix["tools"]["spdiag"].get("start_delay_s", 60))
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("spdiag.start_delay_s must be a finite non-negative number")
        deferred = {"delay": delay, "matrix": matrix}
        matrix = dict(matrix, tools={name: dict(cfg) for name, cfg in matrix["tools"].items()})
        matrix["tools"]["spdiag"]["enabled"] = False
    import benchmark as bm  # .state ledger helpers
    nodes = _profiling_nodes(cluster, matrix, involved_nodes)
    extra_nodes = spdiag_nodes or {}
    service_only = set(extra_nodes) - set(nodes)
    cluster = dict(cluster, nodes=dict(cluster.get("nodes", {}), **extra_nodes))
    nodes += [name for name in extra_nodes if name not in nodes]
    session = {"nodes": nodes, "tools": {}, "remote_out_dir": remote_out_dir,
               "cfg": cfg_name, "matrix_tools": matrix["tools"],
               "node_configs": {name: get_node(cluster, name) for name in nodes}}
    if deferred is not None:
        session["_deferred_spdiag"] = dict(deferred, cluster=cluster,
            nodes=list(involved_nodes), cfg_name=cfg_name,
            remote_out_dir=remote_out_dir, spdiag_nodes=dict(extra_nodes))
    # k8s mixed target lists: the monitor DaemonSet pseudo-nodes (``_monitor``)
    # host ONLY the node-level samplers (mem/urma); the involved benchmark pods
    # run ONLY the in-container tools (spdiag/perf/runqlat/offcputime). Without
    # a monitor pseudo-node (ssh mode, or the pod-level DaemonSet fallback)
    # every target keeps running every enabled tool.
    node_map = cluster.get("nodes") or {}
    has_monitor = any((node_map.get(name) or {}).get("_monitor")
                      for name in nodes)
    def _start_one(node_name):
        ledger = []
        n = get_node(cluster, node_name)
        ip = n["ip"]
        is_monitor = bool(n.get("_monitor"))
        try:
            # remote output dir must exist before any tool writes into it
            _run(ip, n, "mkdir -p {}".format(remote_out_dir))
        except Exception as exc:
            log("[WARN] [profile] mkdir on {}: {}".format(node_name, exc))
            return {}, ledger
        # effective monitor params (thresholds/intervals/slot) travel with the
        # artifacts so report.py can compute leak flags / GiB/s without
        # re-reading profile.json
        mon_cfg = {t: {k: v for k, v in matrix["tools"][t].items()
                       if k not in ("bin", "sudo")}
                   for t in MONITOR_ARTIFACTS
                   if matrix["tools"].get(t, {}).get("enabled")}
        # 报表侧节点显示名 = 节点 IP（k8s=宿主 IP / ssh=管理 IP）；
        # 产物目录仍按节点原名（唯一），标签由本字段覆盖
        if mon_cfg:
            try:
                mon_cfg["node_ip"] = bm._node_display(cluster, n, node_name)
            except Exception:
                pass
            # 日志现场表：监控 pod 名 + 节点侧 profiling 目录（ssh 后 cd 可进）
            mon_cfg["pod"] = str(n.get("_pod") or node_name)
            mon_cfg["remote_dir"] = remote_out_dir
        # monitor.config.json describes the node-level sampler; with a monitor
        # DaemonSet present only its pseudo-nodes write it (the involved pods
        # never run mem/urma in that case).
        if mon_cfg and (is_monitor or not has_monitor):
            try:
                _run(ip, n, "printf '%s' {} > {}/{}".format(
                    shlex.quote(json.dumps(mon_cfg, ensure_ascii=False)),
                    remote_out_dir, MONITOR_CONFIG_FILE))
            except Exception as exc:
                log("[WARN] [profile] monitor config on {}: {}".format(
                    node_name, exc))
        started = {}
        for tool, tcfg in matrix["tools"].items():
            if node_name in service_only and tool != "spdiag":
                continue
            if not tcfg.get("enabled"):
                continue
            # split routing (see has_monitor above): node-level samplers stay
            # on the monitor pseudo-nodes, in-container tools on the benchmark
            # pods. spdiag MUST NOT target a monitor pod: nothing instrumented
            # runs there, so its SHM is never initialized.
            if has_monitor and (tool in MONITOR_ARTIFACTS) != is_monitor:
                continue
            try:
                # presence probe (absolute bin path checked directly).
                # host_tool tools on a monitor DaemonSet pseudo-node probe the
                # NODE binary through the nsenter/chroot wrapper (mdcli lives
                # on the node, never in the image). In-container tools (mem:
                # bash + container /proc//sys are already host views) probe
                # the container itself — the wrapper must not gate them.
                probe = tcfg.get("bin", "")
                host_exec = str(n.get("_host_exec") or "").strip()
                use_host = bool(tcfg.get("host_tool")) and bool(host_exec)
                if use_host:
                    present = _run(
                        ip, n,
                        "{} bash -c {} >/dev/null 2>&1 && echo OK || echo MISSING"
                        .format(host_exec,
                                shlex.quote("command -v {}".format(probe))))
                elif probe.startswith("/"):
                    present = _run(ip, n, "test -x {} && echo OK || echo MISSING".format(probe))
                else:
                    present = _run(ip, n, "command -v {} >/dev/null 2>&1 && echo OK || echo MISSING".format(probe))
                if present != "OK":
                    log_agg("profile.avail", "[profile] {} unavailable on {} -> skipped".format(
                        tool, node_name))
                    continue
                if tcfg.get("sudo"):
                    # privilege probe: without NOPASSWD the tool would die
                    # instantly (stderr is only visible in perf.data.err)
                    if _run(ip, n, "sudo -n true 2>/dev/null && echo OK || echo FAIL") != "OK":
                        log("[WARN] [profile] {} on {}: sudo -n unavailable -> skipped "
                            "(grant NOPASSWD or set \"sudo\": false in the profile)".format(
                                tool, node_name))
                        continue
                if tool == "spdiag":
                    _start_spdiag(ip, n, tcfg, node_name)
                    started[tool] = None
                elif tool == "perf":
                    out_file = "{}/{}".format(remote_out_dir, tcfg.get("output", "perf.data"))
                    err_file = "{}/perf.data.err".format(remote_out_dir)
                    # system-wide sampling until SIGINT (-a); stderr kept in
                    # perf.data.err (collected later) so startup failures
                    # (sudo/paranoid/perf_event settings) stay diagnosable
                    # instead of being swallowed by /dev/null
                    cmd = ("nohup {} record -F {} -a -g --call-graph {} -o {} "
                           "> {} 2>&1 & echo $!").format(
                               _bin(tcfg), tcfg.get("freq", 99),
                               tcfg.get("callgraph", "fp"), out_file, err_file)
                    pid = _run(ip, n, cmd)
                    if pid.strip().isdigit():
                        started[tool] = pid.strip()
                        ledger.extend([_ledger_row(ip, node_name, pid.strip(),
                                                     "perf record", "perf record", cfg_name)])
                elif tool in MONITOR_ARTIFACTS:
                    # mem / urma sampler scripts: pushed next to the outputs
                    # (the orchestrator-side path never exists on the node)
                    local_script = os.path.join(
                        MON_DIR, "{}_monitor.sh".format(tool))
                    remote_script = "{}/{}_monitor.sh".format(remote_out_dir, tool)
                    scp_push(ip, n, [local_script], remote_out_dir)
                    envs = ["OUT_DIR={}".format(shlex.quote(remote_out_dir)),
                            "INTERVAL_S={}".format(int(tcfg.get("interval_s", 1)))]
                    if epoch_base is not None:
                        # orchestrator-clock reference (see start_profiling)
                        envs.append("EPOCH_BASE={}".format(int(epoch_base)))
                    if tool == "mem":
                        envs.append("PROC_PATTERN={}".format(shlex.quote(
                            str(tcfg.get("proc_pattern")
                                or "mooncake_benchmark_client"))))
                    else:  # urma
                        envs.append("SLOT={}".format(int(tcfg.get("slot", 2))))
                        ubpus = tcfg.get("ubpus") or [0, 1]
                        if isinstance(ubpus, (list, tuple)):
                            ubpus = " ".join(str(u) for u in ubpus)
                        envs.append("UBPUS={}".format(shlex.quote(str(ubpus))))
                        if use_host:
                            # borrow the node-installed mdcli through the
                            # nsenter/chroot wrapper (image has no mdcli)
                            envs.append("MDCLI_BIN={}".format(shlex.quote(
                                "{} {}".format(host_exec,
                                               tcfg.get("bin", "mdcli")))))
                    out_file = "{}/{}.err.log".format(remote_out_dir, tool)
                    sudo_prefix = "sudo -n " if tcfg.get("sudo") else ""
                    cmd = "nohup {}env {} bash {} > {} 2>&1 & echo $!".format(
                        sudo_prefix, " ".join(envs), remote_script, out_file)
                    pid = _run(ip, n, cmd)
                    if pid.strip().isdigit():
                        started[tool] = pid.strip()
                        ledger.extend([_ledger_row(
                            ip, node_name, pid.strip(), tool,
                            "bash {}".format(remote_script), cfg_name)])
                else:  # runqlat / offcputime via the shipped bpftrace scripts
                    # the .bt lives orchestrator-side only -> push it next to
                    # the outputs and reference the REMOTE posix path (the
                    # old command embedded the orchestrator-local path, which
                    # never exists on the node -> bpftrace died instantly)
                    local_bt = os.path.join(BT_DIR, "{}.bt".format(tool))
                    remote_bt = "{}/{}.bt".format(remote_out_dir, tool)
                    scp_push(ip, n, [local_bt], remote_out_dir)
                    if tool == "runqlat":
                        args = "INTERVAL={}".format(int(tcfg.get("interval_s", 10)))
                    else:
                        args = "MIN_BLOCK_US={}".format(int(tcfg.get("min_block_us", 1000)))
                    out_file = "{}/{}.out".format(remote_out_dir, tool)
                    # sudo -n env VAR=... : the var must be set AFTER sudo
                    # (sudo resets the environment by default)
                    sudo_prefix = "sudo -n " if tcfg.get("sudo") else ""
                    cmd = "nohup {}env {} {} {} > {} 2>&1 & echo $!".format(
                        sudo_prefix, args, tcfg.get("bin", ""), remote_bt, out_file)
                    pid = _run(ip, n, cmd)
                    if pid.strip().isdigit():
                        started[tool] = pid.strip()
                        marker = "bpftrace {}".format(remote_bt)
                        ledger.extend([_ledger_row(ip, node_name, pid.strip(),
                                                     tool, marker, cfg_name)])
            except Exception as exc:
                log("[WARN] [profile] start {} on {}: {}".format(tool, node_name, exc))
        return started, ledger
    # Remote operations run concurrently; session and state-file writes stay
    # on the caller thread so targets cannot lose each other's ledger rows.
    from concurrent.futures import ThreadPoolExecutor
    workers = max(1, min(int(matrix.get("start_parallelism", 128)), len(nodes)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = [(name, pool.submit(_start_one, name)) for name in nodes]
        for node_name, future in pending:
            try:
                started, ledger = future.result()
            except Exception as exc:
                log("[WARN] [profile] start on {}: {}".format(node_name, exc))
                continue
            if ledger:
                bm.state_append(ledger)
            if started:
                session["tools"][node_name] = started
    # fold the per-node "unavailable -> skipped" lines (console only;
    # benchmark.log keeps each one)
    flush_agg("profile.avail")
    if not session["tools"]:
        return session if deferred is not None else None
    # console: one compact line ("N nodes × [tools]"); benchmark.log keeps
    # the full node -> tools mapping (log_detail is console-silent unless
    # --verbose). Every profiling target runs the same enabled tool set, so
    # one node's list describes all of them.
    tools_by_node = {k: list(v.keys()) for k, v in session["tools"].items()}
    log_detail("[profile] started: {}".format(tools_by_node))
    started_tools = next(iter(tools_by_node.values()))
    log("[profile] started: {} node{} × {}".format(
        len(tools_by_node), "" if len(tools_by_node) == 1 else "s",
        started_tools))
    return session


def launch_deferred_spdiag(session):
    """Called at the measurement deadline; remote startup must not extend it."""
    if not session or session.get("_profiling_stopped"):
        return
    pending = session.get("_deferred_spdiag")
    if not pending:
        return
    previous = session.get("_spdiag_thread")
    if previous is not None and previous.is_alive():
        log("[WARN] [profile] previous spdiag startup still in progress; skipping duplicate launch")
        return
    import threading
    def launch():
        try:
            original = pending["matrix"]
            matrix = dict(original, tools={"spdiag": original["tools"]["spdiag"]})
            log("[profile] delayed spdiag starting: formal measurement +{:g}s".format(pending["delay"]))
            child = start_profiling(pending["cluster"], matrix, pending["nodes"],
                pending["cfg_name"], pending["remote_out_dir"],
                spdiag_nodes=pending["spdiag_nodes"])
            if child:
                for name, tools in child["tools"].items():
                    session["tools"].setdefault(name, {}).update(tools)
                session["node_configs"].update(child["node_configs"])
                session["matrix_tools"]["spdiag"] = matrix["tools"]["spdiag"]
        except Exception as exc:
            log("[WARN] [profile] delayed spdiag start failed: {}".format(exc))
    thread = threading.Thread(target=launch, name="spdiag-delayed-start", daemon=True)
    session["_spdiag_thread"] = thread
    thread.start()


def _wait_artifact_stable(ip, node, out_file, sudo="", polls=15, interval_s=2):
    """Poll the remote artifact size until it stops growing (a big
    system-wide perf.data keeps flushing for seconds after SIGINT).
    Bounded at polls*interval_s; a missing artifact returns immediately."""
    last = -1
    for _ in range(polls):
        try:
            raw = _run(ip, node, "{}stat -c %s {} 2>/dev/null || echo -1".format(
                sudo, out_file), quiet=True)
            size = int(raw.strip() or -1)
        except Exception:
            size = -1
        if size < 0:
            return  # artifact never appeared (tool died) -> nothing to wait for
        if size == last:
            return  # size stabilized -> flush complete
        last = size
        time.sleep(interval_s)


def _wait_pid_gone(ip, node, pid, sudo="", polls=8, interval_s=1):
    """Wait until a sampler pid exits; SIGKILL it if it ignores SIGINT.

    A live appender keeps growing its CSV, which trips scp_pull's post-copy
    size verification ("remote > local") and the artifact gets dropped as
    partial. Waiting for the PROCESS (not for size stability — a slow
    sampler can produce equal consecutive sizes by luck) is the reliable
    condition; SIGINT is the graceful path, SIGKILL the bounded fallback."""
    for _ in range(polls):
        try:
            raw = _run(ip, node, "{}kill -0 {} 2>/dev/null && echo alive "
                                 "|| echo gone".format(sudo, pid),
                       quiet=True)
        except Exception:
            return
        if "gone" in str(raw):
            return
        time.sleep(interval_s)
    try:
        _run(ip, node, "{}kill -9 {} 2>/dev/null || true".format(sudo, pid),
             quiet=True)
    except Exception:
        pass
    time.sleep(0.3)


def _spdiag_show_file(remote_out_dir, session, node):
    """Remote file `spdiag show` writes to for one target.

    k8s benchmark pods write into their OWN per-pod log subdirectory because
    every pod on a node mounts the same hostPath run dir: split writer/reader
    pods would otherwise overwrite one another's spdiag output. The session's
    remote_out_dir is ``<log_dir>/profiling/<cfg>`` (remote_profiling_dir), so
    the pod level slots in before it:
    ``<log_dir>/<pod>/profiling/<cfg>/spdiag.show.txt``
    (host side ``<host_log_root>/<ts>/<pod>/profiling/<cfg>/spdiag.show.txt``).
    ssh nodes keep the historical path (one profiling target per host, so no
    collision). The collected basename stays spdiag.show.txt for both, so the
    text-tree generation and the report/WebUI pairing are unchanged."""
    pod = (node or {}).get("_pod")
    if not pod:
        return "{}/spdiag.show.txt".format(remote_out_dir)
    if "/profiling/" not in remote_out_dir:
        # unexpected custom layout: keep at least the pod isolation
        return "{}/{}/spdiag.show.txt".format(remote_out_dir, pod)
    log_dir = remote_out_dir.rsplit("/profiling/", 1)[0]
    return "{}/{}/profiling/{}/spdiag.show.txt".format(
        log_dir, pod, session.get("cfg", ""))


def _collect_summary(results):
    """One console line summarizing stop_and_collect pulls from the per-node
    results [(node_name, ok_files, fail_count), ...].

    monitor artifacts group per tool (mem.* / urma.*), everything else lists
    per file with its node count; uneven counts inside a tool (a file failed
    on one node) degrade to the explicit per-file form. Returns None for an
    empty result list (caller falls back to the generic fold)."""
    if not results:
        return None
    total = sum(len(files) for _n, files, _f in results)
    nodes = len(results)
    fails = sum(f for _n, _files, f in results)
    counts = {}
    for _node, files, _f in results:
        for fname in files:
            counts[fname] = counts.get(fname, 0) + 1
    parts = []
    for tool, tool_files in MONITOR_ARTIFACTS.items():
        got = [counts.get(f, 0) for f in tool_files]
        if not any(got):
            continue
        if min(got) == max(got):
            parts.append("{}.*×{}".format(tool, got[0]))
        else:
            parts.append("{}.*: {}".format(tool, ", ".join(
                "{}×{}".format(f, c) for f, c in zip(tool_files, got) if c)))
    known = set()
    for fl in MONITOR_ARTIFACTS.values():
        known.update(fl)
    for fname in sorted(f for f in counts if f not in known):
        parts.append("{}×{}".format(fname, counts[fname]))
    msg = "[profile] collected {} files from {} node{}: {}".format(
        total, nodes, "" if nodes == 1 else "s", ", ".join(parts))
    if fails:
        msg += "; {} collect error{} (see [WARN] above)".format(
            fails, "" if fails == 1 else "s")
    return msg


def stop_and_collect(cluster, session, local_prof_dir):
    """Stop sampling, dump spdiag, collect artifacts. Never raises."""
    if not session:
        return
    session["_profiling_stopped"] = True
    thread = session.get("_spdiag_thread")
    if thread is not None:
        thread.join()  # finish an in-flight start before taking the collect snapshot
    import benchmark as bm
    if session.get("node_configs"):
        cluster = dict(cluster or {}, nodes=dict((cluster or {}).get("nodes", {}),
                                       **session["node_configs"]))
    items = list(session["tools"].items())
    # local artifact dir per target: node display name (= node IP in the
    # report), so a human browsing logs/<cfg>/profiling/ sees hosts, not pod
    # names. monitor.config.json (node_ip) stays as-is; legacy pod-name dirs
    # keep reducing correctly. Duplicate display names (misconfigured ssh
    # cluster sharing one management IP) fall back to the original name.
    dir_names = {}
    used_dirs = set()
    for node_name, _tools in items:
        disp = node_name
        try:
            n = get_node(cluster, node_name)
            disp = bm._node_display(cluster, n, node_name) or node_name
        except Exception:
            disp = node_name
        if disp in used_dirs:
            disp = node_name
        if disp in used_dirs:
            i = 2
            while "{}#{}".format(node_name, i) in used_dirs:
                i += 1
            disp = "{}#{}".format(node_name, i)
        used_dirs.add(disp)
        dir_names[node_name] = disp

    def _one(item):
        """Collect one target; returns (node_name, ok_files, fail_count) so
        the caller can fold the per-file console lines into one summary."""
        node_name, tools = item
        n = get_node(cluster, node_name)
        ip = n["ip"]
        remote_out = session["remote_out_dir"]
        collected = []
        remote_paths = {}
        for tool, pid in tools.items():
            tcfg = session["matrix_tools"].get(tool, {})
            try:
                if tool == "spdiag":
                    out_file = _spdiag_show_file(remote_out, session, n)
                    _run(ip, n, "mkdir -p {}".format(
                        out_file.rsplit("/", 1)[0]))
                    _run(ip, n, "{} show > {}".format(_bin(tcfg), out_file))
                    collected.append("spdiag.show.txt")
                    remote_paths["spdiag.show.txt"] = out_file
                elif tool in MONITOR_ARTIFACTS:
                    # Wait for the sampler to EXIT before pulling: a live
                    # appender trips scp_pull's post-copy size check. A
                    # single short settle poll then lets the shell flush.
                    sudo = "sudo -n " if tcfg.get("sudo") else ""
                    if pid:
                        _run(ip, n, "{}kill -INT {} 2>/dev/null || true".format(
                            sudo, pid))
                        _wait_pid_gone(ip, n, pid, sudo)
                    _wait_artifact_stable(
                        ip, n, "{}/{}".format(
                            remote_out, MONITOR_ARTIFACTS[tool][0]),
                        sudo, polls=2)
                    collected.extend(MONITOR_ARTIFACTS[tool])
                elif pid:
                    fname = "perf.data" if tool == "perf" else "{}.out".format(tool)
                    out_file = "{}/{}".format(remote_out, fname)
                    sudo = "sudo -n " if tcfg.get("sudo") else ""
                    # SIGINT so perf flushes its data file gracefully;
                    # sudo-started pids need sudo to signal
                    _run(ip, n, "{}kill -INT {} 2>/dev/null || true".format(sudo, pid))
                    if tool == "perf":
                        # big system-wide captures flush for a while
                        # after SIGINT -> wait for the size to stabilize
                        # instead of a fixed 2s (perf.data.err is created
                        # by the launching shell, so it always collects)
                        _wait_artifact_stable(ip, n, out_file, sudo)
                        collected.append("perf.data.err")
                    else:
                        time.sleep(2)
                    if tcfg.get("sudo"):
                        # privileged run wrote a root-owned artifact
                        # (perf.data): hand it back to the ssh user before
                        # scp; $(id -un) expands remotely as that user
                        _run(ip, n, 'sudo -n chown "$(id -un):$(id -gn)" "{}" '
                                    '2>/dev/null || true'.format(out_file))
                    collected.append(fname)
            except Exception as exc:
                log("[WARN] [profile] stop {} on {}: {}".format(tool, node_name, exc))
        if any(t in MONITOR_ARTIFACTS for t in tools):
            collected.append(MONITOR_CONFIG_FILE)
        node_local = os.path.join(local_prof_dir, dir_names[node_name])
        os.makedirs(node_local, exist_ok=True)
        ok_files = []
        fails = 0
        for fname in collected:
            try:
                scp_pull(ip, n, remote_paths.get(fname)
                         or "{}/{}".format(remote_out, fname), node_local)
                ok_files.append(fname)
                # multi-node folding: benchmark.log keeps every line; the
                # console gets one summary at flush_agg below. Failures use
                # log() (NOT folded) so a broken pull stays fully visible.
                log_agg("profile.collect", "[profile] collected {}/{}".format(
                    node_name, fname))
            except Exception as exc:
                fails += 1
                log("[WARN] [profile] collect {}/{}: {}".format(node_name, fname, exc))
        # text-tree generation from the collected spdiag table: every
        # interface tree under configs/_spdiag_trees/ whose root point
        # matches gets a spdiag_tree.<interface>.txt next to it
        if spdiag_tree_mod is not None and "spdiag.show.txt" in collected:
            try:
                for tree_file in spdiag_tree_mod.generate_trees(
                        os.path.join(node_local, "spdiag.show.txt"),
                        SPDIAG_TREES_DIR, node_local, node_name):
                    log_agg("profile.tree", "[profile] spdiag tree {}/{}".format(
                        node_name, tree_file))
            except Exception as exc:
                log("[WARN] [profile] spdiag tree on {}: {}".format(node_name, exc))
        bm.state_remove([{"ip": ip, "pid": p} for p in tools.values() if p])
        return (node_name, ok_files, fails)

    from concurrent.futures import ThreadPoolExecutor
    results = []
    try:
        with ThreadPoolExecutor(max_workers=max(1, min(8, len(items)))) as pool:
            results = list(pool.map(_one, items))
    except Exception as exc:
        log("[WARN] [profile] stop_and_collect: {}".format(exc))
    # fold the per-file console lines into one structured summary (N nodes x
    # M files would otherwise bury the rest of the console output). A summary
    # build failure degrades to the generic "(+N similar)" fold, never raises.
    try:
        summary = _collect_summary(results)
    except Exception:
        summary = None
    flush_agg("profile.collect", summary)
    flush_agg("profile.tree")


# --------------------------------------------------------------------------
# outlier extraction & time-window slicing (RESULT rows carry HH:MM:SS.micro)
# --------------------------------------------------------------------------

def _ts_to_seconds(ts):
    # "YYYY-MM-DD HH:MM:SS.micro" (dated) or legacy "HH:MM:SS.micro":
    # take the time-of-day part; the caller folds day boundaries forward
    hms = ts.split(" ")[-1] if " " in ts else ts
    h, m, rest = hms.split(":")
    return int(h) * 3600 + int(m) * 60 + float(rest)


def extract_outliers(local_log_dir, threshold_ms):
    """Scan every *.log under local_log_dir for RESULT rows above threshold.

    Returns [{ts, seconds, key, lat_ms, status, file}] sorted by time."""
    out = []
    for root, _dirs, files in os.walk(local_log_dir):
        for f in sorted(files):
            if not f.endswith(".log"):
                continue
            path = os.path.join(root, f)
            for line in open(path, "r", encoding="utf-8", errors="replace"):
                if not line.startswith("RESULT\t"):
                    continue
                parts = line.rstrip("\n").split("\t")
                if len(parts) < 6 or ":" not in parts[1]:
                    continue  # legacy rows without timestamps
                try:
                    lat = float(parts[4])
                except ValueError:
                    continue
                if lat <= threshold_ms:
                    continue
                out.append({"ts": parts[1], "seconds": _ts_to_seconds(parts[1]),
                            "key": parts[3] if len(parts) > 3 else "",
                            "lat_ms": lat, "status": parts[5],
                            "file": os.path.relpath(path, local_log_dir)})
    out.sort(key=lambda x: (x["seconds"], x["file"]))
    return out


def slice_window(prof_dir, center_seconds, window_ms):
    """Slice collected text artifacts (bpftrace .out / spdiag .txt) around
    [center ± window] by per-line HH:MM:SS timestamps. perf.data slicing is
    done node-side with `perf script --time` (hinted by the caller)."""
    half = window_ms / 1000.0
    lo, hi = center_seconds - half, center_seconds + half
    slices = {}
    for root, _dirs, files in os.walk(prof_dir):
        for f in sorted(files):
            path = os.path.join(root, f)
            if not (f.endswith(".out") or f.endswith(".txt")):
                continue
            lines = []
            for line in open(path, "r", encoding="utf-8", errors="replace"):
                # dated "YYYY-MM-DD HH:MM:SS(.micro)" (new RESULT rows) or
                # bare time-of-day (bpftrace/spdiag artifacts)
                for m in re.finditer(
                        r"\b(?:(?:\d{4}-\d{2}-\d{2}) )?(\d{2}:\d{2}:\d{2}(?:\.\d+)?)\b",
                        line):
                    try:
                        s = _ts_to_seconds(m.group(1))
                    except ValueError:
                        continue
                    if lo <= s <= hi:
                        lines.append(line.rstrip("\n"))
                        break
            if lines:
                slices[os.path.relpath(path, prof_dir)] = lines
    return slices
