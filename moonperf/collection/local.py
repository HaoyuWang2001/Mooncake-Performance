"""D 层 · 收集（本地侧原语）：原始日志补算 + partial→reduced 收尾。

职责边界：
- 远端 map（节点/pod 内 logstats → 紧凑产物）由 C 收尾段的传输动作承载；
- 本模块处理**已经回到本机**的产物：raw-only 日志补算 stats/trace，以及
  两阶段 reduce 的 finalize（partial.json.gz → reduced.json）。

脚本实现（logstats/tracestats/report）经 ``scripts/`` 加载：它们是工具层
（非六层），与调用方共享同一份直方图/分位实现。
"""
import gzip
import importlib.util
import json
import os
import re

from utils import log, log_detail

from moonperf.core import paths as core_paths

_MODS = {}

_LOG_SIZE_RE = re.compile(r"_(\d+(?:\.\d+)?)(KB|MB|GB)(?=[._]|$)", re.I)
_LOG_ROLE_RE = re.compile(r"\.(?:writer|reader)_([^/]*?)_(?:c|w|r)\d+"
                          r"(?:_p\d+)?(?:\.(?:writer|reader))?\.log$")


def _script(name, filename):
    """按绝对路径加载 scripts/<filename>（同 benchmark.py 的引入方式）。"""
    if name not in _MODS:
        path = os.path.join(core_paths.ROOT, "scripts", filename)
        spec = importlib.util.spec_from_file_location("mc_" + name, path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _MODS[name] = mod
    return _MODS[name]


def is_client_log(name):
    """真实被测客户端日志（排除阶段日志与 kvtest 实例日志）。"""
    if not name.endswith(".log"):
        return False
    if any(k in name for k in (".ylt.", ".nohup", ".glog", ".exitrc")):
        return False
    if name.endswith(".err.log"):
        return False
    if any(k in name for k in (".generate-data.", ".remove-keys",
                               ".prepare-store.")):
        return False
    if ".kvtest_" in name:
        return False
    return True


def derive_log_meta(path, log_dir):
    """从文件名/目录回溯数据尺寸、角色、节点、pod（本地补算用）。"""
    base = os.path.basename(str(path))
    size = None
    stem = base[:-4] if base.endswith(".log") else (
        base[:-5] if base.endswith(".glog") else base)
    m = _LOG_SIZE_RE.search(stem)
    if m:
        size = m.group(1) + m.group(2).upper()
    role = None
    if ".writer.log" in base or re.search(r"\.writer_[^/]*\.log$", base):
        role = "writer"
    elif ".reader.log" in base or re.search(r"\.reader_[^/]*\.log$", base):
        role = "reader"
    node = None
    m = _LOG_ROLE_RE.search(base)
    if m:
        node = m.group(1)
    pod = None
    try:
        rel = os.path.relpath(str(path), str(log_dir))
        if rel and not rel.startswith("..") and os.sep in rel:
            pod = rel.split(os.sep)[0] or None
    except ValueError:
        pass
    return {"size": size, "role": role, "node": node, "pod": pod}


def data_warmup_cutoff(data):
    """reduced/partial 场景块里最早的一个 warmup_cutoff。"""
    vals = []
    for blk in (data.get("sizes") or {}).values():
        if blk.get("warmup_cutoff") is not None:
            vals.append(float(blk["warmup_cutoff"]))
    return min(vals) if vals else None


def hifreq_sample_rate():
    """env.mooncake.sh 的 MC_HIFREQ_LOG_SAMPLE_RATE（缺省 0.1）。

    路径由 ``core.paths.env_mooncake_path`` 决定：workspace 模式读用户副本，
    否则读仓库模板。
    """
    path = core_paths.env_mooncake_path()
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                m = re.match(
                    r"\s*export\s+MC_HIFREQ_LOG_SAMPLE_RATE=(\S+)", line)
                if m:
                    return float(m.group(1).strip("'\""))
    except (OSError, ValueError):
        pass
    return 0.1


def collect_local_stats(log_dir):
    """raw-only 日志 → *.stats.json（已拉回的 stats 原样保留）。"""
    logstats = _script("logstats", "logstats.py")
    stats = []
    for root, dirs, files in os.walk(log_dir):
        # 监控产物与报表目录不是客户端日志
        dirs[:] = [d for d in dirs if d not in ("profiling", "report")]
        for fn in files:
            if fn.endswith(".stats.json"):
                stats.append(os.path.join(root, fn))
    have = set(stats)
    for root, dirs, files in os.walk(log_dir):
        dirs[:] = [d for d in dirs if d not in ("profiling", "report")]
        for fn in sorted(files):
            if not is_client_log(fn):
                continue
            p = os.path.join(root, fn)
            sp = p + ".stats.json"
            if sp in have:
                continue
            try:
                mi = derive_log_meta(p, log_dir)
                st = logstats.compute_stats(
                    p, size=mi["size"], role=mi["role"], node=mi["node"],
                    pod=mi["pod"], remote_path=p)
                st["meta"]["recomputed"] = True
                with open(sp, "w", encoding="utf-8") as f:
                    json.dump(st, f, ensure_ascii=False,
                              separators=(",", ":"))
                stats.append(sp)
            except Exception as exc:               # noqa: BLE001
                log_detail("[collect] local stats failed for {}: {}".format(
                    fn, exc))
    return sorted(set(stats))


def collect_local_traces(log_dir):
    """trace 统计：已拉回的 *.trace.json，或从 raw .glog 本地补算。"""
    tracestats = _script("tracestats", "tracestats.py")
    traces = []
    for root, _dirs, files in os.walk(log_dir):
        for fn in sorted(files):
            if fn.endswith(".trace.json"):
                traces.append(os.path.join(root, fn))
    have = set(traces)
    sample_rate = hifreq_sample_rate()
    for root, _dirs, files in os.walk(log_dir):
        for fn in sorted(files):
            if not fn.endswith(".glog"):
                continue
            p = os.path.join(root, fn)
            tp = p + ".trace.json"
            if tp in have:
                continue
            try:
                mi = derive_log_meta(p, log_dir)
                st = tracestats.compute_trace_stats(
                    p, sample_rate=sample_rate, size=mi["size"],
                    role=mi["role"], node=mi["node"], pod=mi["pod"])
                st["meta"]["recomputed"] = True
                with open(tp, "w", encoding="utf-8") as f:
                    json.dump(st, f, ensure_ascii=False,
                              separators=(",", ":"))
                traces.append(tp)
            except Exception as exc:               # noqa: BLE001
                log_detail("[collect] local trace stats failed for {}: {}"
                           .format(fn, exc))
    return sorted(set(traces))


def finalize_partial(partial_path, log_dir, *, early_stop=False):
    """单个 partial.json.gz → reduced.json（幂等）；返回 reduced 路径。"""
    report = _script("report", "report.py")
    unit_dir = os.path.dirname(partial_path)
    red = os.path.join(unit_dir, "reduced.json")
    if os.path.isfile(red):
        return red
    with gzip.open(partial_path, "rb") as f:
        data = json.loads(f.read().decode("utf-8"))
    meta = _canonical_meta(report, data.get("meta") or {}, unit_dir)
    data["meta"] = meta
    if early_stop:
        meta["early_stop"] = True
    monitors = report.reduce_monitors(
        log_dir, t0=meta.get("ts_from"), t1=meta.get("ts_to"),
        warmup_cutoff=data_warmup_cutoff(data))
    sites = report.reduce_monitor_sites(log_dir)
    data = report.finalize_digests(
        data, monitors, sites, partial_bytes=os.path.getsize(partial_path))
    tmp = red + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, red)
    log("[collect] finalize {} (digest tails merged, logsite built)"
        .format(os.path.basename(unit_dir)))
    return red


def finalize_stage(log_dir, *, early_stop=False):
    """report/<unit>/partial.json.gz → reduced.json（幂等）。

    digest 尾部合并、监控注入、logsite 建表全部经 scripts/report.py；
    已存在的 reduced.json 原样保留。返回 reduced 路径列表。
    """
    written = []
    pattern = os.path.join(log_dir, "report", "*", "partial.json.gz")
    for partial in sorted(_glob(pattern)):
        written.append(finalize_partial(partial, log_dir,
                                        early_stop=early_stop))
    return written


def _canonical_meta(report, meta, unit_dir):
    """三轴齐备则规范化；老 partial 缺轴时保留原文（WARN，不中断）。"""
    where = "finalize {}".format(os.path.basename(unit_dir))
    try:
        return report.canonical_meta(meta, where)
    except ValueError as exc:
        log("[WARN] {}".format(exc))
        return dict(meta)


def _glob(pattern):
    import glob
    return glob.glob(pattern)
