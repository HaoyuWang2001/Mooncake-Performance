"""C 层 · 远端 map/pull 传输：客户端日志在节点/pod 内就地生成紧凑产物。

编排机只回传统计产物（stats/csvstats/trace），原始日志默认留在节点；
D/E 只读本地副本。与 benchmark.py 的 map 阶段同逻辑（实现为独立副本，
不改动冻结单体）。

入口只有一个：``map_and_pull(ctx, plan, deploy, entries)``，entries 由引擎
在拉起时按真实日志坐标登记（{worker, log, role, size}）。
"""
import importlib.util
import os
import posixpath
import shlex
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from utils import log, log_detail

from moonperf.core import paths as core_paths
from moonperf.deployments import session as deploy_session

_MODS = {}

# kvtest map 进度行间隔（秒）；测试可 monkeypatch 调小
_PROGRESS_INTERVAL = 10.0


def _fanout_limit(n):
    """map 并行度：global.json parallel.fanout_workers（默认 16）与实例数取小。"""
    from utils import FANOUT_WORKERS
    return max(1, min(int(FANOUT_WORKERS or 1), max(1, int(n or 1))))


def _pull_limit(n):
    """产物拉回并行度：parallel.pull_workers（默认 10，受远端 sshd 会话数约束）。"""
    from utils import PULL_WORKERS
    return max(1, min(int(PULL_WORKERS or 1), max(1, int(n or 1))))

_ROLE_OPS = {"writer": "pipeline_write", "reader": "pipeline_read"}


def _script(name, filename):
    if name not in _MODS:
        path = os.path.join(core_paths.ROOT, "scripts", filename)
        spec = importlib.util.spec_from_file_location("mc_map_" + name, path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _MODS[name] = mod
    return _MODS[name]


def _digest_k(globals_cfg):
    """REQ sketch k（datasketches 不可用时 None，由 logstats 显式报错）。"""
    try:
        q = _script("quantiles", "quantiles.py")
    except Exception:                              # noqa: BLE001
        return None
    k = ((globals_cfg or {}).get("quantiles") or {}).get("req_k")
    return q.resolve_k(k) if k is not None else q.DEFAULT_K


def map_and_pull(ctx, plan, deploy, entries):
    """远端 map（每个客户端日志一个 map）→ 拉回紧凑产物。返回产物路径。"""
    entries = [e for e in (entries or []) if e.get("log")]
    if not entries:
        return []
    globals_cfg = ctx.get("globals") or {}
    py = deploy_session.resolve_venv(ctx["cluster"], globals_cfg) or "python3"
    scripts = plan.get("remote_dir") or ""
    digest_k = _digest_k(globals_cfg)
    dry = bool(ctx.get("dry_run"))
    kv = [e for e in entries if e.get("kind") == "kvtest"]
    workers = 1 if dry else _fanout_limit(len(entries))
    if kv and not dry:
        log("[map] kvtest 收集: {} 实例（fanout={}）".format(len(kv), workers))

    def _one(entry):
        if entry.get("kind") == "kvtest":
            return _kvtest_map(ctx, deploy, entry, scripts, plan,
                               globals_cfg, digest_k)
        return _python_map(ctx, deploy, entry, py, scripts, digest_k)

    t0 = time.time()
    produced = []
    if dry or workers <= 1:
        for entry in entries:
            produced += _one(entry)
    else:
        total = len(entries)
        done = 0
        last = t0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_one, e) for e in entries]
            for fut in as_completed(futs):
                produced += fut.result()
                done += 1
                now = time.time()
                if done < total and now - last >= _PROGRESS_INTERVAL:
                    log("[map] 收集进度: {}/{} 实例 ({:.0f}s)".format(
                        done, total, now - t0))
                    last = now
    if not dry:
        log("[map] map+trace 完成: {}/{} 实例 ({:.1f}s)".format(
            len(entries), len(entries), time.time() - t0))
    _pull_products(ctx, plan, deploy, entries)
    _kvtest_partial(ctx, plan, entries)
    return produced


def _python_map(ctx, deploy, entry, py, scripts, digest_k):
    """单日志：logstats --python-map-instance → stats + csvstats（节点侧）。"""
    log_path = entry["log"]
    stats_file = log_path + ".stats.json"
    csv_file = log_path + ".csvstats.json"
    cmd = ("{py} {script} --log {log} --remote-path {log}"
           " --python-map-instance --out-stats {stats}"
           " --out-csvstats {csv}").format(
               py=shlex.quote(py),
               script=shlex.quote(posixpath.join(scripts, "logstats.py")),
               log=shlex.quote(log_path),
               stats=shlex.quote(stats_file), csv=shlex.quote(csv_file))
    if entry.get("worker"):
        cmd += " --node {}".format(shlex.quote(str(entry["worker"])))
    role = entry.get("role")
    if role:
        cmd += " --role {}".format(shlex.quote(str(role)))
    if entry.get("size"):
        cmd += " --size {}".format(shlex.quote(str(entry["size"])))
    op = _ROLE_OPS.get(role)
    if op:
        cmd += " --op {}".format(shlex.quote(op))
    if digest_k is not None:
        cmd += " --digest-k {}".format(int(digest_k))
    if ctx.get("dry_run"):
        log_detail("[map] (dry-run) {} {}".format(entry["worker"], cmd))
        return []
    try:
        deploy.exec(ctx, entry["worker"], cmd)
    except Exception as exc:                       # noqa: BLE001
        log("[WARN] [map] logstats failed on {}: {}".format(
            entry.get("worker"), exc))
        return []
    log_detail("[map] {} -> stats+csvstats".format(
        os.path.basename(log_path)))
    return [stats_file, csv_file]


def _pull_products(ctx, plan, deploy, entries):
    """拉回紧凑产物（原始日志由条件回拉负责）。"""
    log_dir = (plan or {}).get("remote_log_dir") or ""
    if not log_dir:
        return
    local = os.path.join(ctx["ts_dir"], "logs", plan.get("name") or "")
    tasks = []
    # 扁平层产物（python 引擎日志 map）；kvtest 产物在实例目录内
    if any(e.get("kind") != "kvtest" for e in (entries or [])):
        for pattern in ("*.stats.json", "*.csvstats.json", "*.trace.json"):
            tasks.append((posixpath.join(log_dir, pattern), None))
    # kvtest：每进程独立目录 → 定向到实例所在 worker 回拉。不传 worker 会
    # 遍历全部工作单元（24 实例 × 3 pattern × 12 pod = 864 次盲拉）。
    for entry in entries or []:
        if entry.get("kind") != "kvtest" or not entry.get("inst_dir"):
            continue
        for pattern in ("*.stats.json", "*.csvstats.json", "*.trace.json"):
            tasks.append((posixpath.join(entry["inst_dir"], pattern),
                          entry.get("worker")))
    if not tasks:
        return
    t0 = time.time()
    if ctx.get("dry_run"):
        for pattern, worker in tasks:
            deploy.pull_files(ctx, plan, pattern, local, worker=worker)
        return
    workers = _pull_limit(len(tasks))

    def _pull_one(task):
        pattern, worker = task
        return deploy.pull_files(ctx, plan, pattern, local, worker=worker)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(_pull_one, tasks))
    n_files = 0
    if os.path.isdir(local):
        n_files = len([f for f in os.listdir(local) if f.endswith(
            (".stats.json", ".csvstats.json", ".trace.json"))])
    log("[map] 产物拉回: {} 文件 ({:.1f}s)".format(
        n_files, time.time() - t0))


def _kvtest_map(ctx, deploy, entry, scripts, plan, globals_cfg,
                digest_k=None):
    """kvtest 单进程：pod 内 single-pass map（samples+summary）+ trace 产物。"""
    log_base = entry.get("log_base") or entry["log"]
    out_dir = entry.get("out_dir") or ""
    inst_dir = entry.get("inst_dir") or ""
    role = entry.get("role") or ""
    iid = entry.get("iid")
    size = entry.get("size") or ""
    stats_file = log_base + ".stats.json"
    csv_file = log_base + ".csvstats.json"
    source_name = "{}.{}.samples.csv".format(
        os.path.basename(log_base), role)
    epochs = ctx.get("_kvtest_start_epochs") or {}
    epoch_key = str(entry.get("unit") or size or "")
    start = epochs.get(epoch_key)
    if not start:
        start = epochs.get(str(size)) or 0
    warmup = float(((plan.get("cfg") or {}).get("warmup") or {})
                   .get("duration", 0) or 0)
    if plan.get("role"):
        # basic 单角色：二进制在 warmup 后 Reset，样本 elapsed 已从测量起点计
        # （预热行不在 CSV 里）——不能再按预热截断，否则会二次扣 3s。
        if start:
            start = float(start) + warmup
        warmup = 0.0
    node = ((ctx.get("cluster") or {}).get("nodes") or {}).get(
        entry.get("worker")) or {}
    pod = node.get("_pod") or ""
    py = "python3"
    if not pod:
        py = deploy_session.resolve_venv(ctx["cluster"], globals_cfg) or "python3"
    if ctx.get("dry_run"):
        log_detail("[map] (dry-run) kvtest i{} on {}".format(
            iid, entry.get("worker")))
        return []
    cmd = ("{py} {sc} --kvtest-map-instance --kvtest-samples {sa} "
           "--summary {su} --role {role} --size {ds} --iid {iid} "
           "--instance-dir {d} --start-epoch {start} --warmup-s {warm} "
           "--out-stats {os} --out-csvstats {oc} --node {node} --pod {pod} "
           "--remote-path {rp} --source-name {sn}").format(
               py=shlex.quote(py),
               sc=shlex.quote(posixpath.join(scripts, "logstats.py")),
               sa=shlex.quote(posixpath.join(out_dir, "latency_samples.csv")),
               su=shlex.quote(posixpath.join(out_dir, "summary.json")),
               role=shlex.quote(role), ds=shlex.quote(size), iid=iid,
               d=shlex.quote(inst_dir), start=float(start), warm=warmup,
               os=shlex.quote(stats_file), oc=shlex.quote(csv_file),
               node=shlex.quote(entry.get("worker") or ""), pod=shlex.quote(pod),
               rp=shlex.quote(stats_file + ".gz"), sn=shlex.quote(source_name))
    if digest_k is not None:
        cmd += " --digest-k {}".format(int(digest_k))
    try:
        deploy.exec(ctx, entry["worker"], cmd)
    except Exception as exc:                       # noqa: BLE001
        log("[WARN] [map] kvtest logstats failed on {}: {}".format(
            entry.get("worker"), exc))
        return []
    produced = [stats_file, csv_file]
    traces = _kvtest_trace(ctx, deploy, entry, scripts, py, warmup)
    produced += traces
    log_detail("[map] kvtest i{} {} -> stats+csvstats{}".format(
        iid, role, " + trace" if traces else ""))
    return produced


def _kvtest_trace(ctx, deploy, entry, scripts, py, warmup):
    """pod 内 tracestats：glog 分段合并成一个 trace 产物（失败为空）。"""
    log_base = entry.get("log_base") or entry["log"]
    # glog 目录由 wrapper 紧贴真实 LOG_FILE 命名（run_kvtest.sh：
    # dirname(LOG_FILE)/basename(LOG_FILE .log).glog.d）；场景层把 log
    # 覆盖为扁平 legacy 名后与实例目录布局的 log_base 脱节，必须从 log 推导。
    log_file = entry.get("log") or log_base
    if log_file.endswith(".log"):
        log_file = log_file[:-len(".log")]
    glog_dir = log_file + ".glog.d"
    try:
        out = deploy.exec(
            ctx, entry["worker"],
            "find {d} -maxdepth 1 -type f -name '*.INFO.*' 2>/dev/null "
            "| sort".format(d=shlex.quote(glog_dir)))
    except Exception:                              # noqa: BLE001
        return []
    files = [ln.strip() for ln in str(out or "").splitlines() if ln.strip()]
    if not files:
        return []
    trace_file = log_base + ".trace.json"
    cmd = "{py} {sc} {logs}".format(
        py=shlex.quote(py),
        sc=shlex.quote(posixpath.join(scripts, "tracestats.py")),
        logs=" ".join("--log {}".format(shlex.quote(f)) for f in files))
    cmd += " --out {}".format(shlex.quote(trace_file))
    cmd += " --node {} --role {} --size {}".format(
        shlex.quote(entry.get("worker") or ""),
        shlex.quote(entry.get("role") or ""),
        shlex.quote(entry.get("size") or ""))
    if warmup:
        cmd += " --warmup-s {}".format(float(warmup))
    try:
        deploy.exec(ctx, entry["worker"], cmd)
    except Exception as exc:                       # noqa: BLE001
        log_detail("[map] kvtest trace failed i{}: {}".format(
            entry.get("iid"), exc))
        return []
    return [trace_file]


def _kvtest_partial(ctx, plan, entries):
    """本地 partial reduce：stats/csvstats(/trace) -> report/<unit>/partial.json.gz。

    basic 单元名 = combo 标识 ``c{c}_t{t}_{ds}``（对齐 python basic 的单元
    路径）；pipeline 单元名仍为 data size。
    """
    rows = [e for e in (entries or []) if e.get("kind") == "kvtest"]
    if not rows or ctx.get("dry_run"):
        return
    t0 = time.time()
    cfg = plan.get("cfg") or {}
    local = os.path.join(ctx["ts_dir"], "logs", plan.get("name") or "")
    groups = {}
    for entry in rows:
        size = str(entry.get("size") or "")
        unit = str(entry.get("unit") or size)
        groups.setdefault((unit, size), []).append(entry)
    reducer = _script("partial_reduce", "kvtest_partial_reduce.py")
    flags = ctx.get("flags") or {}
    reduced = 0
    for (unit, size), group in groups.items():
        red_dir = os.path.join(local, "report", unit)
        os.makedirs(red_dir, exist_ok=True)
        instances = []
        for entry in group:
            base = os.path.basename(entry.get("log_base") or entry["log"])
            instances.append({
                "iid": int(entry.get("iid") or 0),
                "node": entry.get("worker") or "",
                "pod": ((((ctx.get("cluster") or {}).get("nodes") or {})
                         .get(entry.get("worker")) or {}).get("_pod") or ""),
                "role": entry.get("role") or "",
                "size": size,
                "stats": base + ".stats.json",
                "csvstats": base + ".csvstats.json",
                "trace": (base + ".trace.json"
                          if os.path.isfile(os.path.join(
                              local, base + ".trace.json")) else None),
            })
        meta = {
            "config": plan.get("name") or "",
            "mode": cfg.get("scenario") or "pipeline",
            "scenario": cfg.get("scenario") or "pipeline",
            "engine": "kvtest",
            "deploy": ctx.get("deploy") or "",
            "launch_mode": "single",
            "qps_target": plan.get("total_qps") or 0,
            "protocol": cfg.get("protocol") or "",
            "cluster_cfg": os.path.basename(flags.get("cluster") or ""),
            "global_cfg": os.path.basename(flags.get("global_cfg") or ""),
            "profile_cfg": os.path.basename(flags.get("profile") or ""),
            "early_stop": False, "unit": size, "unit_size": size,
            "warmup_s": float((cfg.get("warmup") or {})
                              .get("duration", 0) or 0),
        }
        nc = next((e.get("num_clients") for e in group
                   if e.get("num_clients") is not None), None)
        nt = next((e.get("num_threads") for e in group
                   if e.get("num_threads") is not None), None)
        if nc is not None:
            meta["unit_clients"] = int(nc)
        if nt is not None:
            meta["unit_threads"] = int(nt)
        job = {"dir": local, "out": os.path.join(red_dir, "partial.json.gz"),
               "ds": size, "meta": meta, "instances": instances}
        try:
            reducer.run(job)
            reduced += 1
        except Exception as exc:                   # noqa: BLE001
            log("[WARN] [map] kvtest partial reduce failed ({}): {}".format(
                unit, exc))
    log("[map] partial reduce 完成: {} 组 ({:.1f}s)".format(
        reduced, time.time() - t0))
