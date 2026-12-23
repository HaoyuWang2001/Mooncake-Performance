"""E 层 · 报表实现（自 benchmark.py 机械下沉的纯函数集合）。

本模块只做数据转换与本地文件渲染：CSV 投影、HTML/overview 渲染、detail 汇总、
中间产物清理、PNG 兼容绘图、effective cfg 归档。调用方是
``moonperf.report.interface.Reporter``；不读写模块全局以外的最小状态
（渲染累加器 ``REPORT_ACC`` 由 Reporter 在每次运行内使用）。

依赖方向：E → scripts/（report/logstats 直方图与模板）+ D（本地补算）+
A 的规划面（scenarios/engines）。不出现其它层实现。
"""
import csv
import glob
import gzip
import json
import os
import re
import shutil
import subprocess
import sys
import time

from utils import get_node, log, log_detail, parse_data_size

from moonperf.collection import local as _collect
from moonperf.core import paths as core_paths
from moonperf.engines.kvtest import config as kvtest_config
from moonperf.engines.kvtest import plan as kvtest_engine_plan
from moonperf.scenarios import base as scenario_base

ROOT = core_paths.ROOT
RESULTS_DIR = core_paths.RESULTS_DIR
SCRIPTS_DIR = os.path.join(core_paths.ROOT, "scripts")
CONFIGS_DIR = core_paths.CONFIGS_DIR

KVTEST_WRITER_OPS = kvtest_config.WRITER_OPS
KVTEST_READER_OPS = kvtest_config.READER_OPS


class Flags:
    """flags dict 的只读属性视图（getattr 兼容既定函数体）。"""

    def __init__(self, mapping):
        self._mapping = dict(mapping or {})

    def __getattr__(self, name):
        return self._mapping.get(name)


def build_runs(cfg):
    return scenario_base.runs("basic", cfg)


def data_size_list(cfg):
    return scenario_base.data_size_list(cfg)


def pipeline_plan(cfg, node_count=1):
    return scenario_base.plan("pipeline", cfg, node_count)


def kvtest_plan(cfg, node_count=1):
    if cfg.get("scenario") == "basic":
        sp = scenario_base.plan("basic", cfg, node_count)
        return kvtest_engine_plan.single_role_plan(
            cfg, sp.get("base") or sp, sp.get("role"))
    base_cfg = dict(cfg)
    base_cfg.pop("client", None)
    plan = pipeline_plan(base_cfg, node_count)
    return kvtest_engine_plan.adapt_plan(cfg, plan, node_count)


# ---- D 层复用（本地补算 / finalize / 脚本加载）----
_collect_local_stats = _collect.collect_local_stats
_collect_local_traces = _collect.collect_local_traces
_derive_log_meta = _collect.derive_log_meta
_is_client_log = _collect.is_client_log
_data_warmup_cutoff = _collect.data_warmup_cutoff
_hifreq_sample_rate = _collect.hifreq_sample_rate


def _logstats_module():
    return _collect._script("logstats", "logstats.py")


def _trace_module():
    return _collect._script("tracestats", "tracestats.py")


def _finalize_partial(partial_path, local_log_dir, early_stop=False):
    """D 的 finalize 写盘并返回 reduced 路径；E 的渲染契约需要数据本体。"""
    result = _collect.finalize_partial(partial_path, local_log_dir,
                                       early_stop=early_stop)
    if isinstance(result, str) and os.path.isfile(result):
        with open(result, "r", encoding="utf-8") as f:
            return json.load(f)
    return result


def _kvtest_finalize_stage(local_log_dir, early_stop=False):
    return _collect.finalize_stage(local_log_dir, early_stop=early_stop)


def _kvtest_writer_operation(cfg):
    return kvtest_config.writer_operation(cfg)


def _kvtest_reader_operation(cfg):
    return kvtest_config.reader_operation(cfg)



# ---- LATENCY_THRESHOLD_US ----
LATENCY_THRESHOLD_US = (2000, 5000, 6000, 7000, 8000, 9000, 10000, 20000)


# ---- LATENCY_THRESHOLD_COLUMNS ----
LATENCY_THRESHOLD_COLUMNS = [">{}us".format(value)
                             for value in LATENCY_THRESHOLD_US]


# ---- LATENCY_SUMMARY_COLUMNS ----
LATENCY_SUMMARY_COLUMNS = [
    "min_ms", "avg_ms", "p50_ms", "p90_ms", "p95_ms", "p99_ms",
    "p999_ms", "p9999_ms", "max_ms",
] + LATENCY_THRESHOLD_COLUMNS


# ---- BASIC_CSV_HEADER ----
BASIC_CSV_HEADER = [
    "scenario", "work_mode", "operation", "node", "topology", "protocol",
    "num_clients", "num_threads",
    "data_size", "key_count", "batch_size", "put_ratio", "duration", "warmup_duration",
    "target_qps",
    "total", "fail", "fail_rate", "qps",
] + LATENCY_SUMMARY_COLUMNS + [
    "ok", "total_bytes", "wall_s",
    "throughput_mb_s", "throughput_gb_s",
]


# ---- PIPELINE_CSV_HEADER ----
PIPELINE_CSV_HEADER = [
    "config_name",
    "scenario", "work_mode", "operation", "role", "node", "instance", "topology", "protocol",
    "num_threads", "notify_threads",
    "data_size", "key_count", "batch_size", "duration", "warmup_duration",
    "client_count", "notify_count", "store_count",
    "base_qps", "qps_multiple", "target_qps", "notify_pipeline", "traffic_mode",
    "total", "fail", "fail_rate", "qps",
] + LATENCY_SUMMARY_COLUMNS + [
    "success", "total_bytes", "wall_s",
    "throughput_mb_s", "throughput_gb_s",
    "queue_wait_avg_ms", "queue_wait_max_ms", "max_depth",
    "notify_async", "notify_max_inflight", "notify_submitted", "notify_ok",
    "notify_fail", "notify_inflight_peak", "notify_backpressure_ms",
    "notify_drain_ms", "notify_avg_ms", "notify_max_ms",
    "notify_queue_size", "notify_queue_peak", "notify_queue_wait_avg_ms",
    "notify_queue_wait_max_ms", "notify_connections_created", "notify_connections_reused",
]


# ---- KVTEST_CSV_HEADER ----
KVTEST_CSV_HEADER = [
    "config_name",
    "scenario", "work_mode", "operation", "role", "node", "instance", "topology", "protocol",
    "num_threads", "notify_threads",
    "data_size", "key_pool_size", "batch_size", "duration", "warmup_duration",
    "client_count", "notify_count", "store_count",
    "base_qps", "qps_multiple", "target_qps",
    "total", "fail", "fail_rate", "qps",
] + LATENCY_SUMMARY_COLUMNS + [
    "success", "total_bytes", "wall_s",
    "throughput_mb_s", "throughput_gb_s",
    "verify_failures",
    "notify_submitted", "notify_ok", "notify_fail",
    "notify_avg_ms", "notify_max_ms",
    "queue_wait_avg_ms", "queue_wait_max_ms",
]


# ---- collapse_config_name ----
def collapse_config_name(rows):
    """Fill config_name only on the first row of each group (previous-row
    comparison), so repeated values stay blank for a grouped display."""
    out = []
    prev = None
    for r in rows:
        r2 = dict(r)
        name = r2.get("config_name", "")
        r2["config_name"] = name if name and name != prev else ""
        if name:
            prev = name
        out.append(r2)
    return out


# ---- _write_detail_csv ----
def _write_detail_csv(ts_dir, categories, all_rows):
    """Run-level benchmark_detail.csv assembly (main and --rebuild-report
    share it): pick the header from the scenario categories, keep only the
    writer/reader TOTAL rows for pipeline/kvtest, collapse repeated
    config_name cells. Returns the written path."""
    if categories == {"pipeline"}:
        # P2：pipeline 的 per-config CSV 已是 KVTEST schema（两引擎统一）；
        # 历史 rebuild 的旧行仍是 PIPELINE schema，按行键选择表头。
        _kv_rows = any("key_pool_size" in r for r in all_rows)
        detail_header = KVTEST_CSV_HEADER if _kv_rows else PIPELINE_CSV_HEADER
        detail_rows = collapse_config_name(all_rows)
    elif categories == {"kvtest"}:
        detail_header = KVTEST_CSV_HEADER
        detail_rows = collapse_config_name(all_rows)
    elif categories == {"basic"}:
        detail_header = BASIC_CSV_HEADER
        detail_rows = list(all_rows)
    else:
        # mixed / empty (rebuild may see a subset): ordered union of headers
        detail_header = [c for c in BASIC_CSV_HEADER]
        for extra in (PIPELINE_CSV_HEADER, KVTEST_CSV_HEADER):
            for c in extra:
                if c not in detail_header:
                    detail_header.append(c)
        detail_rows = list(all_rows)
    detail_csv = os.path.join(ts_dir, "benchmark_detail.csv")
    with open(detail_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=detail_header)
        writer.writeheader()
        for row in detail_rows:
            writer.writerow(row)
    log("detail -> {}".format(detail_csv))
    return detail_csv


# ---- resolve_store_node_ips ----
def resolve_store_node_ips(cluster, store_node_names):
    """Resolve global.json 'mooncake_store_nodes' (node NAMES from
    cluster.json) into the set of their management IPs. Unknown names fail
    loudly: a store node that cluster.json does not define is a config error.
    """
    ips = set()
    for name in store_node_names or []:
        n = get_node(cluster, name)
        # k8s store nodes outside this config's involved set have no pod
        # (no "ip") — topology is informational only, fall back to the pod
        # name / node name so detection stays best-effort instead of a crash
        ips.add(n.get("ip") or n.get("_pod") or name)
    return ips


# ---- _REPORT_MOD ----
_REPORT_MOD = [None]


# ---- _REPORT_ACC ----
_REPORT_ACC = []      # [{data, report_html}] accumulated for the run overview


# ---- _report_module ----
def _report_module():
    if _REPORT_MOD[0] is None:
        import importlib.util as _ilu
        spec = _ilu.spec_from_file_location(
            "mc_report", os.path.join(SCRIPTS_DIR, "report.py"))
        mod = _ilu.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _REPORT_MOD[0] = mod
    return _REPORT_MOD[0]


# ---- _build_report_params ----
def _build_report_params(cfg, meta, nodes=0):
    """Flatten scenario config + run context into an ordered [[label, value]]
    list for the report's 参数配置 section. Empty fields are omitted."""
    meta = meta or {}
    cfg = cfg or {}
    sc = meta.get("scenario") or cfg.get("scenario")
    eng = (meta.get("engine") or cfg.get("engine")
           or ("kvtest" if cfg.get("scenario") == "kvtest" else "python"))
    out = []

    def add(label, value):
        if value is None or value == "" or value == [] or value == {}:
            return
        if isinstance(value, bool):
            value = "是" if value else "否"
        out.append([label, value])

    add("场景", cfg.get("scenario"))
    add("协议", cfg.get("protocol"))
    add("工作模式", cfg.get("work_mode") or cfg.get("mode"))
    add("流量模式", cfg.get("traffic_mode"))
    ds = cfg.get("data_size")
    if isinstance(ds, (list, tuple)):
        add("数据大小", "、".join(str(x) for x in ds))
    else:
        add("数据大小", ds)
    # 单元报表（一个 size×combo）：只显示本单元的 size / 并发参数
    if meta.get("unit_size"):
        _override_param(out, "数据大小", meta["unit_size"])
    if sc != "pipeline":
        # basic 单元 = combo×size：客户端数/线程数取单元 meta（两引擎同口径）
        _override_param(out, "客户端数", meta.get("unit_clients"))
        _override_param(out, "线程数", meta.get("unit_threads"))
    if cfg.get("duration"):
        add("采集时长", "{} s".format(cfg.get("duration")))
    warm = cfg.get("warmup") or {}
    if warm.get("duration"):
        add("预热时长", "{} s（并入正式窗口，前 {}s 不计入统计）".format(
            warm["duration"], warm["duration"]))
    add("batch_size", cfg.get("batch_size"))
    add("操作", cfg.get("operation"))
    add("key_count", cfg.get("key_count"))
    qps = cfg.get("base_qps") or cfg.get("target_qps")
    mult = cfg.get("qps_multiple") or 1
    if qps:
        try:
            per_node_qps = float(qps) * float(mult)
            if sc == "pipeline":
                # pipeline 的 base_qps 是「每节点」速率：完整写出集群口径，
                # 并给出读 QPS（写总量 × notify_count）
                if nodes:
                    write_total = per_node_qps * int(nodes)
                    add("目标写 QPS", "{:g} × {} 节点 = {:g}".format(
                        per_node_qps, int(nodes), write_total))
                    notify = int(cfg.get("notify_count") or 0)
                    if notify:
                        add("目标读 QPS", "{:g} × {} 读 = {:g}".format(
                            write_total, notify, write_total * notify))
                else:
                    add("目标写 QPS", "{:g}".format(per_node_qps))
            else:
                add("目标 QPS", "{:g} × {:g} = {:g}".format(
                    float(qps), float(mult), per_node_qps))
        except (TypeError, ValueError):
            add("目标 QPS", qps)
    add("notify_count", cfg.get("notify_count"))
    wr = cfg.get("writer") or {}
    rd = cfg.get("reader") or {}
    add("notify_threads", cfg.get("notify_threads") or wr.get("notify_threads"))
    add("writer.operation", wr.get("operation"))
    add("writer.count_per_node", wr.get("count_per_node"))
    add("reader.operation", rd.get("operation"))
    add("reader.count_per_node", rd.get("count_per_node"))
    add("reader.num_threads", rd.get("num_threads"))
    add("client.count_per_node", (cfg.get("client") or {}).get("count_per_node"))
    # store 数量（=每节点 store 数 × 节点数，直接配置；仅展示）
    add("store_count_per_node", cfg.get("store_count_per_node"))
    add("cpu_shard", cfg.get("cpu_shard"))
    add("numa_bind", cfg.get("numa_bind"))
    # 运行上下文
    add("部署", {"ssh": "真机", "k8s": "k8s"}.get(
        meta.get("deploy"), meta.get("deploy")))
    add("启动方式", {"single": "单任务", "rank_recall": "Rank+Recall"}.get(
        meta.get("launch_mode"), meta.get("launch_mode")))
    if nodes:
        add("节点数", nodes)
    add("客户端总数", meta.get("clients"))
    add("cluster 配置", meta.get("cluster_cfg"))
    add("global 配置", meta.get("global_cfg"))
    add("profile 配置", meta.get("profile_cfg"))
    return out


# ---- _unit_of ----
def _unit_of(path, mode):
    """Report unit for one stats/trace file (delegates to the scenario).

    Legacy artifacts may still carry mode="kvtest"; their unit shape is the
    pipeline one (size)."""
    name = mode if mode in scenario_base.SCENARIO_NAMES else "pipeline"
    return scenario_base.unit_of(name, path)


# ---- _unit_groups ----
def _unit_groups(paths, mode):
    """Group file paths by report unit, preserving discovery order."""
    name = mode if mode in scenario_base.SCENARIO_NAMES else "pipeline"
    return scenario_base.unit_groups(name, paths)


# ---- _stats_window ----
def _stats_window(loaded):
    """(t0, t1, warmup_cutoff) epoch seconds covering these stats.

    warmup_cutoff = earliest stat's warmup boundary (None when the data has
    no warmup phase). t0 is the report time origin; the monitor series are
    rebased onto it by reduce_monitors()."""
    t0 = t1 = cutoff = None
    for st in loaded or []:
        m = st.get("meta") or {}
        if m.get("ts_from") is not None:
            t0 = m["ts_from"] if t0 is None else min(t0, m["ts_from"])
        if m.get("ts_to") is not None:
            t1 = m["ts_to"] if t1 is None else max(t1, m["ts_to"])
        if m.get("warmup_cutoff") is not None:
            cutoff = (float(m["warmup_cutoff"]) if cutoff is None
                      else min(cutoff, float(m["warmup_cutoff"])))
    return t0, t1, cutoff


# ---- _override_param ----
def _override_param(params, label, value):
    if value is None or value == "":
        return params
    for p in params:
        if p and p[0] == label:
            p[1] = value
            return params
    params.append([label, value])
    return params


# ---- _PARTIAL_REDUCER ----
_PARTIAL_REDUCER = [None]


# ---- _partial_reducer ----
def _partial_reducer():
    """partial reduce 驱动（两引擎共用；stdout 打印保留）。"""
    if _PARTIAL_REDUCER[0] is None:
        import importlib.util
        path = os.path.join(SCRIPTS_DIR, "kvtest_partial_reduce.py")
        spec = importlib.util.spec_from_file_location(
            "partial_reduce", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _PARTIAL_REDUCER[0] = mod
    return _PARTIAL_REDUCER[0]


# ---- _python_unit_reduce ----
def _python_unit_reduce(local_log_dir, unit, meta, early_stop=False):
    """python 单元：map 产物（stats+csvstats）-> partial -> finalize -> reduced.json。"""
    unit_dir = os.path.join(local_log_dir, "report", unit["name"])
    os.makedirs(unit_dir, exist_ok=True)
    instances = []
    for i, sp in enumerate(unit["paths"]):
        with open(sp, "r", encoding="utf-8") as f:
            st = json.load(f)
        m = st.get("meta") or {}
        csvp = sp[:-len(".stats.json")] + ".csvstats.json"
        if not os.path.isfile(csvp):
            raise RuntimeError(
                "python map 未产出 csvstats: {}".format(csvp))
        tracep = None
        cand = sp.replace(".log.stats.json", ".trace.json")
        if os.path.isfile(cand):
            tracep = os.path.relpath(cand, local_log_dir)
        instances.append({
            "iid": i, "node": m.get("node") or "", "pod": m.get("pod") or "",
            "role": m.get("role") or "", "size": unit["size"],
            "stats": os.path.relpath(sp, local_log_dir),
            "csvstats": os.path.relpath(csvp, local_log_dir),
            "trace": tracep})
    partial = os.path.join(unit_dir, "partial.json.gz")
    _partial_reducer().run({"dir": local_log_dir, "out": partial,
                            "ds": unit["size"], "meta": meta,
                            "instances": instances})
    data = _finalize_partial(partial, local_log_dir,
                             early_stop=early_stop)
    red = os.path.join(unit_dir, "reduced.json")
    tmp = red + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, red)
    return data


# ---- _generate_report_units ----
def _generate_report_units(cfg, local_log_dir, args, early_stop=False,
                           qps_target=0, launch_mode="single",
                           mode="pipeline", nodes=0, engine="python"):
    """Unit-based report generation: ONE self-contained report.html per
    (data_size × combo) unit, in <local_log_dir>/report/<unit>/.
    Returns the list of written report paths (empty on failure)."""
    rp = _report_module()
    stats = _collect_local_stats(local_log_dir)
    if not stats:
        log_detail("[report] no client logs under {}; skipped".format(
            local_log_dir))
        return []
    traces_all = _collect_local_traces(local_log_dir)
    cfg_name = os.path.splitext(os.path.basename(
        cfg.get("__cfg_path__") or "scenario"))[0]
    echarts = os.path.join(ROOT, "webui", "web", "vendor", "echarts.min.js")
    units = _unit_groups(stats, mode)
    traces_by_unit = {}
    for tp in traces_all:
        key, _n, _l, _c, _t, _s = _unit_of(tp, mode)
        traces_by_unit.setdefault(key, []).append(tp)
    written = []
    for key, u in units.items():
        loaded = rp.load(u["paths"])
        if not loaded:
            continue
        t0, t1, wcut = _stats_window(loaded)
        # P1-B：页头「测试开始于」取数据中最早的采样时刻（节点的绝对时间），
        # 而不是报表生成时刻（旧实现写入 time.strftime 的构建墙钟）
        _started = (time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t0))
                    if t0 is not None else time.strftime("%Y-%m-%d %H:%M:%S"))
        # basic 的合并日志每个 combo 一份，客户端数取自文件名 c{C}；
        # pipeline 一个单元 = 一个 size，客户端数按实际 stats 计。
        n_clients = (u["c"] if (mode == "basic" and u["c"])
                     else len(loaded))
        meta = {
            "config": cfg_name,
            "mode": mode,
            "scenario": mode,
            "engine": engine,
            "deploy": getattr(args, "deploy", "") or "",
            "launch_mode": launch_mode,
            "clients": n_clients,
            "qps_target": qps_target,
            "protocol": cfg.get("protocol") or "",
            "started": _started,
            "early_stop": bool(early_stop),
            "cluster_cfg": os.path.basename(getattr(args, "cluster", "") or ""),
            "global_cfg": os.path.basename(getattr(args, "global_cfg", "") or ""),
            "profile_cfg": os.path.basename(getattr(args, "profile", "") or ""),
            "unit": u["label"],
            "unit_size": u["size"],
            "unit_clients": u["c"],
            "unit_threads": u["t"],
        }
        meta["params"] = _build_report_params(cfg, meta, nodes=nodes)
        meta = rp.canonical_meta(meta, "unit meta " + u["name"])
        for _k, _v in (cfg.get("_report_context") or {}).items():
            if _v:
                meta[_k] = _v
        if engine == "kvtest":
            data = rp.reduce_scenario(
                loaded, meta,
                monitors=rp.reduce_monitors(local_log_dir, t0=t0, t1=t1,
                                            warmup_cutoff=wcut),
                traces=rp.load(traces_by_unit.get(key, [])),
                monitor_sites=rp.reduce_monitor_sites(local_log_dir))
        else:
            try:
                data = _python_unit_reduce(local_log_dir, u, meta,
                                           early_stop=early_stop)
            except RuntimeError as exc:
                # 提前停止/失败路径可能没跑到 map（无 csvstats）：partial 契约
                # 不可用，退化为内存 reduce 出「不完整」报表并显式告警。
                if not early_stop:
                    raise
                log("[WARN] [report] stopped run without csvstats ({}); "
                    "falling back to the legacy in-memory reduce".format(exc))
                data = rp.reduce_scenario(
                    loaded, meta,
                    monitors=rp.reduce_monitors(
                        local_log_dir, t0=t0, t1=t1, warmup_cutoff=wcut),
                    traces=rp.load(traces_by_unit.get(key, [])),
                    monitor_sites=rp.reduce_monitor_sites(local_log_dir))
        out_dir = os.path.join(local_log_dir, "report", u["name"])
        html, _datajs = rp.render_scenario(
            data, out_dir, echarts,
            rel_base=os.path.relpath(out_dir, ROOT).replace(os.sep, "/"))
        try:
            os.makedirs(out_dir, exist_ok=True)
            with open(os.path.join(out_dir, "meta.json"), "w",
                      encoding="utf-8") as f:
                json.dump(meta, f, ensure_ascii=False, indent=1)
        except OSError as exc:
            log_detail("[report] meta.json write failed: {}".format(exc))
        log("[report] {} · {} -> {}".format(
            cfg_name, u["label"], os.path.relpath(html, ROOT)))
        _REPORT_ACC.append({"data": data, "report_html": html,
                            "config": cfg_name, "unit": u["label"]})
        written.append(html)
    return written


# ---- REPORT_SCENARIOS ----
REPORT_SCENARIOS = ("basic", "pipeline")


# ---- _report_scenario ----
def _report_scenario(cfg, explicit=None, engine="python"):
    """Report format: explicit basic | pipeline only (no engine inference)."""
    for cand in (explicit, (cfg or {}).get("scenario")):
        if cand in REPORT_SCENARIOS:
            return cand
    raise ValueError(
        "report scenario requires scenario=basic|pipeline "
        "(legacy/engine-derived shapes are not supported)")


# ---- _slim_overview_unit ----
def _slim_overview_unit(sc):
    """Overview-only projection of one unit's reduce payload.

    The parent (rank+recall) overview renders cards from summary fields only,
    so drop the per-sample bins/series here to keep overview_units.json small;
    the full payload stays in the unit's own data.js."""
    out = {}
    for key, val in sc.items():
        if key == "sizes":
            out["sizes"] = {
                size: {"summary": (z or {}).get("summary")}
                for size, z in (val or {}).items()}
        elif key == "monitors":
            out["monitors"] = {"summary": (val or {}).get("summary")}
        else:
            out[key] = val
    return out


# ---- _write_overview_units ----
def _write_overview_units(ov_dir, run_name, accs):
    """Persist the slim per-unit index beside the overview.html.

    scripts/run_rank_recall.py merges the two children's indexes into one
    parent overview. WARN-only: never affects this run's reports."""
    try:
        units = []
        for acc in accs:
            sc = _slim_overview_unit(dict(acc["data"]))
            sc["unit"] = acc.get("unit") or ""
            units.append({
                "report_html": acc.get("report_html") or "",
                "unit": sc["unit"],
                "sc": sc,
            })
        os.makedirs(ov_dir, exist_ok=True)
        with open(os.path.join(ov_dir, "overview_units.json"), "w",
                  encoding="utf-8") as f:
            json.dump({"run": run_name, "units": units}, f,
                      ensure_ascii=False)
    except Exception as exc:
        log_detail("[report] overview_units.json write failed: {}".format(exc))


# ---- _render_run_overview ----
def _render_run_overview(ts_dir, mode="", accs=None):
    """Render the run-level overview.html from the scenarios accumulated so
    far (also used by the STOP path and --rebuild-report via ``accs``).
    WARN-only, never raises outward."""
    if accs is None:
        if not _REPORT_ACC:
            return None
        # snapshot: a STOP can race a background post-processing unit that is
        # still appending to the accumulator
        accs = list(_REPORT_ACC)
    if not accs:
        return None
    rp = _report_module()
    ov_dir = os.path.join(ts_dir, "report")
    scenarios = []
    for acc in accs:
        rel = os.path.relpath(acc["report_html"], ov_dir)
        sc = dict(acc["data"], report_rel=rel.replace(os.sep, "/"))
        sc["unit"] = acc.get("unit") or ""
        scenarios.append(sc)
    _write_overview_units(ov_dir, os.path.basename(ts_dir), accs)
    by_node = {}
    for sc in scenarios:
        for n in sc.get("nodes") or []:
            e = by_node.setdefault(n.get("node"),
                                   {"node": n.get("node"), "pods": 0,
                                    "bytes": 0})
            e["pods"] += n.get("pods") or 0
            e["bytes"] += n.get("bytes") or 0
    run_meta = {
        "run": os.path.basename(ts_dir), "mode": mode,
        "started": time.strftime("%Y-%m-%d %H:%M:%S"),
        "nodes": sorted(by_node.values(), key=lambda x: -(x.get("bytes") or 0)),
    }
    # 现场索引：从场景 meta 里取 host 日志根目录 / run_id / namespace
    for _sc in scenarios:
        _m = _sc.get("meta") or {}
        for _k in ("host_log_root", "remote_log_dir", "run_id",
                   "k8s_namespace"):
            if _m.get(_k) and not run_meta.get(_k):
                run_meta[_k] = _m[_k]
    run_meta.setdefault("run_id", os.path.basename(ts_dir))
    return rp.render_overview(run_meta, scenarios, ov_dir,
                               rel_base=os.path.relpath(
                                   ov_dir, ROOT).replace(os.sep, "/"))


# ---- KEEP_INTERMEDIATE_DIRS ----
KEEP_INTERMEDIATE_DIRS = ("report", "profiling")


# ---- _verify_config_reports ----
def _verify_config_reports(log_dir):
    """True only when every expected unit rendered a self-contained
    report.html + data.js (and no unit is missing). Report generation is
    WARN-only, so a failed write must be detected explicitly before any
    intermediate artifact is deleted. Returns (ok, detail)."""
    stats = _collect_local_stats(log_dir)
    # controller 数据面：map/reduce 在 controller 完成，本地没有 stats.json，
    # 单元由 report/<size>/reduced.json 定义（渲染产物同目录校验）。
    reds = sorted(glob.glob(os.path.join(log_dir, "report", "*",
                                         "reduced.json")))
    if not stats and not reds:
        return False, "no local stats"
    meta = {}
    try:
        with open(os.path.join(log_dir, "report", "meta.json"),
                  "r", encoding="utf-8") as f:
            meta = json.load(f) or {}
    except (OSError, ValueError):
        meta = {}
    engine = meta.get("engine") or (
        "kvtest" if meta.get("mode") == "kvtest" else "python")
    _sc = meta.get("scenario") or meta.get("mode")
    if _sc not in REPORT_SCENARIOS:
        # 无顶层 meta：reduced 单元存在即 pipeline，否则 basic（按单元目录）
        _sc = "pipeline" if reds else "basic"
    scenario = _report_scenario({"scenario": _sc}, None, engine)
    if reds:
        # reduced 的目录名就是单元身份（P2 起 python 也走 partial->finalize；
        # 无顶层 report/meta.json 时用 stats 推断 scenario 会误判 basic）。
        units = {("size", os.path.basename(os.path.dirname(r))):
                 {"name": os.path.basename(os.path.dirname(r))}
                 for r in reds}
    else:
        units = _unit_groups(stats, scenario)
    if not units:
        return False, "no report unit"
    rep = os.path.join(log_dir, "report")
    if not os.path.isdir(rep):
        return False, "no report dir"
    for u in units.values():
        d = os.path.join(rep, u["name"])
        html = os.path.join(d, "report.html")
        data_js = os.path.join(d, "data.js")
        for path in (html, data_js):
            try:
                if os.path.getsize(path) <= 0:
                    return False, "empty " + os.path.basename(path)
            except OSError:
                return False, "missing " + os.path.basename(path)
        try:
            with open(html, "rb") as f:
                f.seek(max(0, os.path.getsize(html) - 2048))
                tail = f.read()
        except OSError:
            return False, "unreadable report.html"
        if b"</html>" not in tail:
            return False, "truncated report.html"
    dirs = [x for x in os.listdir(rep)
            if os.path.isdir(os.path.join(rep, x))]
    if len(dirs) != len(units):
        return False, "unit count mismatch ({} != {})".format(
            len(dirs), len(units))
    return True, "{} unit(s)".format(len(units))


# ---- _cleanup_config_intermediates ----
def _cleanup_config_intermediates(log_dir):
    """Remove every intermediate artifact under logs/<cfg>/ once its reports
    are verified. report/ (the final artifact) and profiling/ (monitor CSVs,
    deliberately retained) always stay; run-level CSVs live outside this
    directory and are never touched."""
    removed = 0
    for entry in sorted(os.listdir(log_dir)):
        if entry in KEEP_INTERMEDIATE_DIRS:
            continue
        path = os.path.join(log_dir, entry)
        try:
            if os.path.isdir(path):
                removed += sum(len(files) for _r, _d, files in os.walk(path))
                shutil.rmtree(path)
            else:
                os.remove(path)
                removed += 1
        except OSError as exc:
            log("[WARN] cannot remove intermediate {}: {}".format(path, exc))
    return removed


# ---- _cleanup_run_intermediates ----
def _cleanup_run_intermediates(ts_dir, failed_scenarios, args):
    """Delete per-config intermediates (python + kvtest, basic + pipeline)
    after a fully successful run, once each config's report tree verifies.

    Whole-run escape hatches: --keep-intermediates / MC_KEEP_INTERMEDIATES=1,
    --pull-raw-logs / --png (the user explicitly asked for raw logs), and
    --no-report (nothing to verify). Failed configs keep everything; STOP /
    Ctrl+C bypass this run-end block entirely (StopRequested unwinds main)."""
    if (getattr(args, "keep_intermediates", False)
            or os.environ.get("MC_KEEP_INTERMEDIATES", "0") == "1"):
        log("intermediates kept (--keep-intermediates / "
            "MC_KEEP_INTERMEDIATES=1)")
        return 0
    if getattr(args, "pull_raw_logs", False) or getattr(args, "png", False):
        log("intermediates kept (--pull-raw-logs / --png)")
        return 0
    if getattr(args, "no_report", False):
        log("intermediates kept (--no-report: no report to verify)")
        return 0
    failed = set(failed_scenarios or [])
    logs = os.path.join(ts_dir, "logs")
    if not os.path.isdir(logs):
        return 0
    total = 0
    for name in sorted(os.listdir(logs)):
        d = os.path.join(logs, name)
        if not os.path.isdir(d):
            continue
        if name in failed:
            log("[report] intermediates kept for failed config {}".format(name))
            continue
        ok, detail = _verify_config_reports(d)
        if not ok:
            log("[WARN] intermediates kept for {}: {}".format(name, detail))
            continue
        n = _cleanup_config_intermediates(d)
        total += n
        log("[report] {} verified ({}); removed {} intermediate file(s)"
            .format(name, detail, n))
    if total:
        log("[report] intermediate artifacts removed: {} file(s)".format(total))
    return total


# ---- _kvtest_render_stage ----
def _kvtest_render_stage(cfg, local_log_dir, args):
    """Render one HTML report per finalized reduced.json unit."""
    rp = _report_module()
    echarts = os.path.join(ROOT, "webui", "web", "vendor", "echarts.min.js")
    cfg_name = os.path.splitext(os.path.basename(
        (cfg or {}).get("__cfg_path__") or "scenario"))[0]
    written = []
    for red in sorted(glob.glob(os.path.join(
            local_log_dir, "report", "*", "reduced.json"))):
        with open(red, "r", encoding="utf-8") as f:
            data = json.load(f)
        meta = data.get("meta") or {}
        if not meta.get("params"):
            # legacy _kvtest_report_meta_base 同源：参数卡由运行期 cfg +
            # 节点数生成（live partial 不带 params 时在此补齐）
            meta = dict(meta)
            meta["params"] = _build_report_params(
                cfg, meta, nodes=_runtime_nodes(cfg))
            data = dict(data, meta=meta)
        out_dir = os.path.dirname(red)
        html, _datajs = rp.render_scenario(
            data, out_dir, echarts,
            rel_base=os.path.relpath(out_dir, ROOT).replace(os.sep, "/"))
        try:
            with open(os.path.join(out_dir, "meta.json"), "w",
                      encoding="utf-8") as f:
                json.dump(data.get("meta") or {}, f, ensure_ascii=False,
                          indent=1)
        except OSError as exc:
            log_detail("[report] meta.json write failed: {}".format(exc))
        _REPORT_ACC.append({
            "data": data, "report_html": html,
            "config": os.path.splitext(os.path.basename(
                (cfg or {}).get("__cfg_path__") or "scenario"))[0],
            "unit": os.path.basename(out_dir)})
        log("[report] {} · {} -> {}".format(
            cfg_name, os.path.basename(out_dir),
            os.path.relpath(html, ROOT)))
        written.append(html)
    return written


# ---- _kvtest_generate_reports ----
def _kvtest_generate_reports(cfg, local_log_dir, args, early_stop=False,
                             scenario=None):
    """kvtest report chain: finalize (digests/monitors/logsite) -> render.

    WARN-only at the caller boundary: a report failure never fails the
    benchmark, but a missing/failed finalize is logged loudly (the CSV in
    _post_process_config depends on reduced.json)."""
    if getattr(args, "no_report", False) or getattr(args, "dry_run", False):
        return None
    try:
        if not _kvtest_finalize_stage(local_log_dir, early_stop=early_stop):
            log_detail("[report] no kvtest partial products under {}; "
                       "skipped".format(local_log_dir))
            return None
        return _kvtest_render_stage(cfg, local_log_dir, args) or None
    except Exception as exc:
        log("[WARN] kvtest report failed: {}".format(exc))
        return None


# ---- parse_benchmark_log ----
def parse_benchmark_log(paths, op_filter=None):
    if isinstance(paths, (str, os.PathLike)):
        paths = [paths]
    # stats-first: raw logs are no longer pulled by default — the compact
    # *.stats.json (remote logstats map) carries every metric this parser
    # returns. Raw parsing remains the fallback (--png / failure pulls /
    # legacy runs). Per-role files are already role-filtered, so op_filter is
    # not needed on the stats path.
    stats = []
    for p in paths:
        sp = str(p) if str(p).endswith(".stats.json") else str(p) + ".stats.json"
        st = load_stats(sp) if os.path.isfile(sp) else None
        if st is not None:
            stats.append(st)
    if stats and len(stats) == len(paths):
        return _merge_stats_aggs(stats, op_filter=op_filter)
    latencies = []
    lat_sum_ms = 0.0
    ok = fail = 0
    total_bytes = 0
    starts = []
    walls = []
    queue_waits = []
    max_depth = 0
    notify = {k: 0 for k in (
        "notify_submitted", "notify_ok", "notify_fail", "notify_inflight_peak",
        "notify_backpressure_ms", "notify_drain_ms", "notify_max_ms",
        "notify_queue_peak", "notify_queue_wait_max_ms",
        "notify_connections_created", "notify_connections_reused")}
    notify_elapsed_sum = 0.0
    notify_queue_wait_sum = 0.0
    for path in paths:
        for line in open(path, "r", encoding="utf-8", errors="replace"):
            line = line.rstrip("\n")
            if line.startswith("RESULT\t"):
                parts = line.split("\t")
                # RESULT rows carry a leading wall-clock timestamp
                # (HH:MM:SS.micro) since the plotting feature; legacy rows
                # from older runs start with the op name directly. Detect
                # and offset accordingly — both formats stay parseable.
                off = 1 if len(parts) > 1 and TS_PREFIX.match(parts[1]) else 0
                if len(parts) < 5 + off:
                    continue
                op = parts[1 + off]
                if op_filter is not None and op != op_filter:
                    continue
                # key_count (pipeline): writer 6th field, reader 7th field
                # (after op); basic lines and old logs have none -> 1
                kc = 1
                try:
                    if op == "pipeline_write" and len(parts) > 5 + off:
                        kc = int(parts[5 + off])
                    elif op == "pipeline_read" and len(parts) > 6 + off:
                        kc = int(parts[6 + off])
                except ValueError:
                    pass
                # latency statistics count successful samples only; totals are
                # key-based for pipeline (kc per RESULT line)
                if parts[4 + off] == "OK":
                    ok += kc
                    latencies.append(float(parts[3 + off]))
                    lat_sum_ms += float(parts[3 + off])
                else:
                    fail += kc
                if op == "pipeline_read" and len(parts) > 5 + off:
                    try:
                        queue_waits.append(float(parts[5 + off]))
                    except ValueError:
                        pass
            elif line.startswith("META\t"):
                try:
                    meta = json.loads(line.split("\t", 1)[1])
                except ValueError:
                    continue
                if meta.get("mode") in ("benchmark", "pipeline", "pipeline_reader", "pipeline_writer"):
                    starts.append(float(meta.get("start_ts", 0.0)))
            elif line.startswith("SUMMARY\t"):
                try:
                    s = json.loads(line.split("\t", 1)[1])
                except ValueError:
                    continue
                total_bytes += int(s.get("bytes", 0))
                walls.append(float(s.get("wall_s", 0.0)))
                max_depth = max(max_depth, int(s.get("max_depth", 0)))
                if (s.get("mode") == "pipeline_writer_summary" and
                        op_filter in (None, "pipeline_write")):
                    for k in notify:
                        if k in ("notify_inflight_peak", "notify_max_ms",
                                 "notify_queue_peak", "notify_queue_wait_max_ms"):
                            notify[k] = max(notify[k], s.get(k, 0))
                        else:
                            notify[k] += s.get(k, 0)
                    notify_elapsed_sum += s.get("notify_avg_ms", 0) * (
                        s.get("notify_ok", 0) + s.get("notify_fail", 0))
                    notify_queue_wait_sum += s.get("notify_queue_wait_avg_ms", 0) * (
                        s.get("notify_ok", 0) + s.get("notify_fail", 0))
    latencies.sort()
    if starts and len(walls) == len(starts):
        ends = [s + w for s, w in zip(starts, walls)]
        wall = max(ends) - min(starts)
    else:
        wall = 0.0
    n = len(latencies)
    total = ok + fail
    completed = notify["notify_ok"] + notify["notify_fail"]
    notify["notify_avg_ms"] = notify_elapsed_sum / completed if completed else 0.0
    notify["notify_queue_wait_avg_ms"] = notify_queue_wait_sum / completed if completed else 0.0
    return dict(notify, **{
        "total": total,
        "total_bytes": total_bytes,
        "wall_s": wall,
        "throughput_mb_s": (total_bytes / wall / 1024.0 ** 2) if wall > 0 else 0.0,
        "throughput_gb_s": (total_bytes / wall / 1024.0 ** 3) if wall > 0 else 0.0,
        "avg_ms": (sum(latencies) / n) if n else 0.0,
        "min_ms": percentile(latencies, 0.0),
        "p50_ms": percentile(latencies, 0.50),
        "p90_ms": percentile(latencies, 0.90),
        "p95_ms": percentile(latencies, 0.95),
        "max_ms": percentile(latencies, 1.0),
        "p99_ms": percentile(latencies, 0.99),
        "p999_ms": percentile(latencies, 0.999),
        "p9999_ms": percentile(latencies, 0.9999),
        "lat_sum_ms": lat_sum_ms,
        "ok": ok,
        "fail": fail,
        "qps": (ok / wall) if wall > 0 else 0.0,
        "fail_rate": (fail * 100.0 / total) if total else 0.0,
        "queue_wait_avg_ms": (sum(queue_waits) / len(queue_waits)) if queue_waits else 0.0,
        "queue_wait_max_ms": max(queue_waits) if queue_waits else 0.0,
        "max_depth": max_depth,
    }, **{
        column: sum(1 for latency in latencies
                    if latency > threshold_us / 1000.0)
        for threshold_us, column in zip(
            LATENCY_THRESHOLD_US, LATENCY_THRESHOLD_COLUMNS)
    })


# ---- load_stats ----
def load_stats(path):
    """Load one logstats <log>.stats.json (None when missing/corrupt)."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


# ---- _merge_stats_op ----
def _merge_stats_op(stats_list, op, ls):
    """Aggregate ONE op across stats files (CSV rows of mixed put/get runs)."""
    total = ok = fail = 0
    ok_rows = 0
    lat_sum = 0.0
    hist = {}
    gmin = gmax = None
    total_bytes = 0
    wall = 0.0
    max_depth = 0
    versions = set()
    ts_from = ts_to = None
    th_counts = dict.fromkeys(LATENCY_THRESHOLD_COLUMNS, 0)
    _digest_items = []
    for st in stats_list:
        o = (st.get("ops") or {}).get(op) or {}
        _dg = ((st.get("digest") or {}).get("ops") or {}).get(op)
        if _dg:
            _digest_items.append(_dg)
        for column in LATENCY_THRESHOLD_COLUMNS:
            th_counts[column] += int(o.get(column, 0) or 0)
        n_ok = int(o.get("ok") or 0)
        ok += int(o.get("keys_ok", n_ok) or 0)
        fail += int(o.get("keys_fail", o.get("fail") or 0) or 0)
        total += int(o.get("keys") or 0)
        ok_rows += n_ok
        lat_sum += float(o.get("avg_ms") or 0.0) * n_ok
        for b, n in (o.get("hist") or {}).items():
            hist[int(b)] = hist.get(int(b), 0) + int(n)
        if o.get("min_ms") is not None:
            gmin = (float(o["min_ms"]) if gmin is None
                    else min(gmin, float(o["min_ms"])))
        if o.get("max_ms") is not None:
            gmax = (float(o["max_ms"]) if gmax is None
                    else max(gmax, float(o["max_ms"])))
        meta = st.get("meta") or {}
        if isinstance(meta.get("hist_version"), int):
            versions.add(meta["hist_version"])
        if meta.get("ts_from") is not None:
            ts_from = meta["ts_from"] if ts_from is None else min(
                ts_from, meta["ts_from"])
        if meta.get("ts_to") is not None:
            ts_to = meta["ts_to"] if ts_to is None else max(
                ts_to, meta["ts_to"])
        for kind, payload in st.get("summaries") or []:
            if kind != "summary":
                continue
            max_depth = max(max_depth, int(payload.get("max_depth", 0) or 0))
            total_bytes += int(payload.get("bytes", 0) or 0)
            wall = max(wall, float(payload.get("wall_s", 0) or 0))
    span = (ts_to - ts_from) if (ts_from is not None and ts_to is not None) else 0.0
    wall = wall or span
    edges = ls.EDGES_BY_VERSION.get(max(versions), ls.BIN_EDGES) if versions \
        else ls.BIN_EDGES
    def pct(q, key=None):
        # 统一分位口径（与报表/CSV 实例行同一 helper）
        v = ls.unified_pct(hist, _digest_items or None, q, edges, gmax=gmax)
        return 0.0 if v is None else round(v, 4)

    return {
        "total": total,
        "total_bytes": total_bytes,
        "wall_s": wall,
        "throughput_mb_s": (total_bytes / wall / 1024.0 ** 2)
        if wall > 0 else 0.0,
        "throughput_gb_s": (total_bytes / wall / 1024.0 ** 3)
        if wall > 0 else 0.0,
        "avg_ms": (lat_sum / ok_rows) if ok_rows else 0.0,
        "min_ms": gmin if gmin is not None else 0.0,
        "max_ms": gmax if gmax is not None else 0.0,
        "p50_ms": pct(0.50, "p50_ms"), "p90_ms": pct(0.90, "p90_ms"),
        "p95_ms": pct(0.95, "p95_ms"),
        "p99_ms": pct(0.99, "p99_ms"), "p999_ms": pct(0.999, "p999_ms"),
        "p9999_ms": pct(0.9999, "p9999_ms"),
        **th_counts,
        "lat_sum_ms": lat_sum,
        "ok": ok, "fail": fail,
        # YLT unified semantics: qps = successful requests / wall,
        # fail_rate is a percentage
        "qps": (ok / wall) if wall > 0 else 0.0,
        "fail_rate": (fail * 100.0 / total) if total else 0.0,
        "queue_wait_avg_ms": 0.0,
        "queue_wait_max_ms": 0.0,
        "max_depth": max_depth,
    }


# ---- _merge_stats_aggs ----
def _merge_stats_aggs(stats_list, op_filter=None):
    """Merge one or more per-instance stats into the agg dict shape that
    parse_benchmark_log returns (CSV TOTAL rows / multi-file aggregates):
    key-based counts sum, wall = timestamp span, percentiles from the merged
    histogram, queue-wait weighted by qw sample count.

    op_filter (mixed basic runs: separate put/get rows) is honoured from the
    per-op aggregates instead of silently returning the combined numbers."""
    ls = _logstats_module()
    if op_filter is not None:
        # true mixed logs (several ops in one file) need per-op aggregation;
        # role-filtered pipeline logs contain only that op, so the combined
        # merge stays authoritative (queue-wait / bytes / max_depth included)
        ops_seen = set()
        for st in stats_list:
            ops_seen.update((st.get("ops") or {}).keys())
        if ops_seen - {op_filter}:
            return _merge_stats_op(stats_list, op_filter, ls)
    # single instance: the stats global fields are already exact (or
    # histogram-derived by the same ladder) — use them verbatim instead of
    # re-deriving from the rounded histogram buckets
    if len(stats_list) == 1:
        st = stats_list[0]
        g = st.get("global") or {}
        meta = st.get("meta") or {}
        max_depth = 0
        total_bytes = 0
        wall = 0.0
        for kind, payload in st.get("summaries") or []:
            if kind != "summary":
                continue
            max_depth = max(max_depth, int(payload.get("max_depth", 0) or 0))
            total_bytes += int(payload.get("bytes", 0) or 0)
            wall = max(wall, float(payload.get("wall_s", 0) or 0))
        total = g.get("key_total") or 0
        ok = g.get("key_ok") or 0
        fail = g.get("key_fail") or 0
        wall = wall or (meta.get("wall_s") or 0.0)
        return {
            "total": total,
            "total_bytes": total_bytes,
            "wall_s": wall,
            "throughput_mb_s": (total_bytes / wall / 1024.0 ** 2)
            if wall > 0 else 0.0,
            "throughput_gb_s": (total_bytes / wall / 1024.0 ** 3)
            if wall > 0 else 0.0,
            "avg_ms": g.get("avg_ms") or 0.0,
            "min_ms": g.get("min_ms") or 0.0,
            "max_ms": g.get("max_ms") or 0.0,
            "p50_ms": g.get("p50_ms") or 0.0,
            "p90_ms": g.get("p90_ms") or 0.0,
            "p95_ms": g.get("p95_ms") or 0.0,
            "p99_ms": g.get("p99_ms") or 0.0,
            "p999_ms": g.get("p999_ms") or 0.0,
            "p9999_ms": g.get("p9999_ms") or 0.0,
            **{column: int(g.get(column, 0) or 0)
               for column in LATENCY_THRESHOLD_COLUMNS},
            "lat_sum_ms": (g.get("avg_ms") or 0.0) * (g.get("ok") or 0),
            "ok": ok,
            "fail": fail,
            "qps": (ok / wall) if wall > 0 else 0.0,
            "fail_rate": (fail * 100.0 / total) if total else 0.0,
            "queue_wait_avg_ms": (g.get("qw_avg_ms")
                                  if g.get("qw_avg_ms") is not None else 0.0),
            "queue_wait_max_ms": (g.get("qw_max_ms")
                                  if g.get("qw_max_ms") is not None else 0.0),
            "max_depth": max_depth,
        }
    total = ok = fail = ok_rows = 0
    lat_sum = 0.0
    qw_sum = 0.0
    qw_n = 0
    qw_max = 0.0
    max_depth = 0
    total_bytes = 0
    ts_from = ts_to = None
    wall_summary = 0.0
    hist = {}
    _digest_items = []
    th_counts = dict.fromkeys(LATENCY_THRESHOLD_COLUMNS, 0)
    for st in stats_list:
        g = st.get("global") or {}
        meta = st.get("meta") or {}
        for column in LATENCY_THRESHOLD_COLUMNS:
            th_counts[column] += int(g.get(column, 0) or 0)
        total += g.get("key_total") or 0
        ok += g.get("key_ok") or 0
        fail += g.get("key_fail") or 0
        rows_ok = g.get("ok") or 0
        ok_rows += rows_ok
        lat_sum += (g.get("avg_ms") or 0.0) * rows_ok
        if g.get("qw_avg_ms") is not None:
            n = g.get("qw_n")
            n = rows_ok if n is None else n
            qw_sum += g["qw_avg_ms"] * n
            qw_n += n
            qw_max = max(qw_max, g.get("qw_max_ms") or 0.0)
        if meta.get("ts_from") is not None:
            ts_from = meta["ts_from"] if ts_from is None else min(
                ts_from, meta["ts_from"])
        if meta.get("ts_to") is not None:
            ts_to = meta["ts_to"] if ts_to is None else max(
                ts_to, meta["ts_to"])
        for b, n in (st.get("histogram") or {}).items():
            hist[int(b)] = hist.get(int(b), 0) + n
        _dg = (st.get("digest") or {})
        if _dg.get("global"):
            _digest_items.append(_dg["global"])
        for kind, payload in st.get("summaries") or []:
            if kind != "summary":
                continue
            max_depth = max(max_depth, int(payload.get("max_depth", 0) or 0))
            total_bytes += int(payload.get("bytes", 0) or 0)
            wall_summary = max(wall_summary, float(payload.get("wall_s", 0) or 0))
    span = (ts_to - ts_from) if (ts_from is not None and ts_to is not None) else 0.0
    # single instance: the client SUMMARY wall is authoritative (it excludes
    # connection setup); multi-instance: the common timestamp span
    wall = wall_summary if len(stats_list) == 1 and wall_summary > 0 else span
    n_rows = ok_rows
    hist_versions = {(st.get("meta") or {}).get("hist_version")
                     for st in stats_list}
    hist_edges = ls.EDGES_BY_VERSION.get(
        max(v for v in hist_versions if isinstance(v, int)), ls.BIN_EDGES) \
        if any(isinstance(v, int) for v in hist_versions) else ls.BIN_EDGES
    return {
        "total": total,
        "total_bytes": total_bytes,
        "wall_s": wall,
        "throughput_mb_s": (total_bytes / wall / 1024.0 ** 2) if wall > 0 else 0.0,
        "throughput_gb_s": (total_bytes / wall / 1024.0 ** 3) if wall > 0 else 0.0,
        "avg_ms": (lat_sum / n_rows) if n_rows else 0.0,
        "min_ms": (ls.hist_percentile(hist, 0.0, hist_edges) if hist else 0.0),
        "max_ms": (ls.hist_percentile(hist, 1.0, hist_edges) if hist else 0.0),
        **{key: (ls.unified_pct(hist, _digest_items or None, q, hist_edges)
                 if hist else 0.0)
           for q, key in ((0.50, "p50_ms"), (0.90, "p90_ms"),
                          (0.95, "p95_ms"), (0.99, "p99_ms"),
                          (0.999, "p999_ms"), (0.9999, "p9999_ms"))},
        **th_counts,
        "lat_sum_ms": lat_sum,
        "ok": ok,
        "fail": fail,
        "qps": (ok / wall) if wall > 0 else 0.0,
        "fail_rate": (fail * 100.0 / total) if total else 0.0,
        "queue_wait_avg_ms": (qw_sum / qw_n) if qw_n else 0.0,
        "queue_wait_max_ms": qw_max,
        "max_depth": max_depth,
    }


# ---- write_scenario_csv ----
def write_scenario_csv(local_log_dir, cfg, ts, cfg_path, cluster=None,
                       mooncake_store_nodes=None, result_dir=None):
    """拓扑判定（IP 匹配）：节点的 cluster.json `ip` 出现在
    mooncake_store_nodes 各节点的 `ip` 集合中即 local_node。"""
    # cluster=None (--rebuild-report without a discoverable cluster config):
    # topology is informational only — degrade instead of failing loudly
    if cluster is None:
        mooncake_store_nodes = []
    store_ips = resolve_store_node_ips(
        cluster or {}, mooncake_store_nodes or [])

    def topo_of(nodename):
        if not nodename or cluster is None:
            return ""
        try:
            nip = get_node(cluster, nodename)["ip"]
        except (KeyError, RuntimeError):
            return "remote_node"
        return "local_node" if nip in store_ips else "remote_node"

    name = os.path.splitext(os.path.basename(cfg_path))[0]
    out_csv = os.path.join(
        result_dir or os.path.join(RESULTS_DIR, ts),
        "{}.csv".format(name))
    rows = []
    is_pipeline = cfg.get("scenario") == "pipeline"
    is_kvtest = cfg.get("engine") == "kvtest"
    # 两引擎共用「reduced.json -> CSV」：pipeline 的 python 在 P2 起也走
    # partial->finalize（report/<unit>/reduced.json）；无 reduced 的旧 run
    # 仍走 stats 聚合回退（只读历史）。
    _reduced_docs = glob.glob(os.path.join(
        local_log_dir, "report", "*", "reduced.json"))
    _use_reduced = is_kvtest or (is_pipeline and bool(_reduced_docs))
    if is_pipeline and not _use_reduced:
        raise RuntimeError(
            "pipeline CSV requires report/<unit>/reduced.json (legacy stats "
            "aggregation was removed; rebuild from partial.json.gz first)")
    if _use_reduced:
        # CSV 只消费两阶段 reduce 的最终产物 report/<unit>/reduced.json：
        # instances（逐进程正式统计）+ role_summaries（digest 合并分位）。
        plan = kvtest_plan(cfg) if is_kvtest else pipeline_plan(cfg)
        duration = float(cfg.get("duration", 0) or 0)
        if is_kvtest:
            writer_op = KVTEST_WRITER_OPS[_kvtest_writer_operation(cfg)]
            reader_op = KVTEST_READER_OPS[_kvtest_reader_operation(cfg)]
        else:
            writer_op = (cfg.get("writer") or {}).get("operation") or "put"
            reader_op = (cfg.get("reader") or {}).get("operation") or "get"
        reduced = {}
        for _red in sorted(glob.glob(os.path.join(
                local_log_dir, "report", "*", "reduced.json"))):
            try:
                with open(_red, "r", encoding="utf-8") as f:
                    reduced[os.path.basename(os.path.dirname(_red))] = \
                        json.load(f)
            except (OSError, ValueError) as exc:
                log("[WARN] kvtest reduced {}: {}".format(
                    os.path.relpath(_red, ROOT), exc))

        def base_row(role, instance, nodename, ds, combo_c=None,
                     combo_t=None):
            if role == "client":
                op = (cfg.get("operation")
                      or ((cfg.get("reader") or {}).get("operation"))
                      or ((cfg.get("writer") or {}).get("operation")) or "")
            else:
                op = writer_op if role == "writer" else reader_op
            role_key = "_writer_count" if role == "writer" else "_reader_count"
            if cfg.get(role_key) is not None:
                client_count = int(cfg[role_key])
            else:
                role_cfg = (cfg.get(role, {}) or {}) or (cfg.get("client", {}) or {})
                client_count = "N*{}".format(role_cfg.get("count_per_node", 1))
            try:
                node_ip = get_node(cluster, nodename)["ip"] if cluster else nodename
            except (KeyError, RuntimeError):
                node_ip = nodename
            runtime_pools = cfg.get("_kvtest_key_pool", {}) or {}
            if str(ds) in runtime_pools:
                effective_pool = runtime_pools[str(ds)]
            elif is_kvtest:
                effective_pool = (cfg.get("kvtest", {}) or {}).get(
                    "key_pool_size", "")
            else:
                effective_pool = ((cfg.get("_key_space") or {}).get(str(ds))
                                  or cfg.get("key_count", ""))
            if role == "client" and combo_t is not None:
                row_threads = int(combo_t)
            else:
                row_threads = (
                    ((plan.get("writer_threads") or
                      (cfg.get("writer", {}) or {}).get("num_threads", 1))
                     if plan.get("role") == "writer"
                     else plan.get("reader_threads") or 1)
                    if role == "client" else
                    ((plan.get("writer_threads") or
                      (cfg.get("writer", {}) or {}).get("num_threads", 1))
                     if role == "writer" else plan["reader_threads"]))
            row = {
                "config_name": name,
                "scenario": cfg["scenario"],
                "work_mode": cfg.get("work_mode", cfg.get("mode", "")),
                "operation": op,
                "role": role,
                "node": node_ip,
                "instance": instance,
                "topology": topo_of(nodename) if nodename else "",
                "protocol": cfg["protocol"],
                "num_threads": row_threads,
                "notify_threads": plan["notify_threads"] if role == "writer" else "",
                "data_size": ds,
                # effective pool: auto value recorded at run time, else the
                # explicit kvtest.key_pool_size config value
                "key_pool_size": effective_pool,
                "batch_size": cfg.get("batch_size", ""),
                "duration": cfg.get("duration", ""),
                "warmup_duration": cfg.get(
                    "_kvtest_warmup_duration",
                    (cfg.get("warmup", {}) or {}).get("duration", 0)),
                "client_count": client_count,
                "notify_count": plan["notify_count"],
                "store_count": ("N*{}".format(cfg.get("store_count_per_node"))
                                if cfg.get("store_count_per_node") else ""),
                "base_qps": cfg.get("base_qps", ""),
                "qps_multiple": cfg.get("qps_multiple", ""),
                "target_qps": (cfg.get("target_qps")
                               if role == "client" else plan["total_qps"]),
            }
            if role == "client":          # BASIC 表头才消费 key_count
                row["key_count"] = cfg.get("key_count", "")
            return row

        def fill_metrics(row, inst):
            total = int(inst.get("total") or 0)
            ok = int(inst.get("success") or 0)
            fail = int(inst.get("failure") or 0)
            wall = float(inst.get("wall_s") or 0)
            row["total"] = total
            row["success"] = ok
            row["fail"] = fail
            row["fail_rate"] = (fail * 100.0 / total) if total else 0.0
            row["total_bytes"] = int(inst.get("bytes") or 0)
            row["wall_s"] = wall
            row["qps"] = (ok / wall) if wall > 0 else 0.0
            row["throughput_mb_s"] = (row["total_bytes"] / wall / 1024.0 ** 2
                                      if wall > 0 else 0.0)
            row["throughput_gb_s"] = row["throughput_mb_s"] / 1024.0
            for k in ("avg_ms", "min_ms", "max_ms"):
                row[k] = round(float(inst.get(k) or 0), 4)
            for k in ("p50_ms", "p90_ms", "p95_ms", "p99_ms",
                      "p999_ms", "p9999_ms"):
                v = (inst.get("pcts") or {}).get(k)
                row[k] = round(float(v), 4) if v is not None else ""
            for k in LATENCY_THRESHOLD_COLUMNS:
                row[k] = int((inst.get("thresholds") or {}).get(k) or 0)
            for k in ("qps", "fail_rate", "throughput_mb_s",
                      "throughput_gb_s"):
                row[k] = round(row[k], 2)

        def fill_notify(row, inst):
            nt = inst.get("notify") or {}
            row["notify_submitted"] = int(nt.get("submitted") or 0)
            row["notify_ok"] = int(nt.get("ok") or 0)
            row["notify_fail"] = int(nt.get("fail") or 0)
            row["notify_avg_ms"] = round(float(nt.get("avg_ms") or 0), 4)
            row["notify_max_ms"] = round(float(nt.get("max_ms") or 0), 4)

        def fill_queue(row, inst):
            q = inst.get("queue") or {}
            row["queue_wait_avg_ms"] = round(float(q.get("avg_ms") or 0), 4)
            row["queue_wait_max_ms"] = round(float(q.get("max_ms") or 0), 4)

        def weighted_of(inst_rows, value_key, weight_key="total"):
            weighted = [(float(r.get(value_key, 0) or 0),
                         int(r.get(weight_key, 0) or 0))
                        for r in inst_rows]
            weight = sum(w for _v, w in weighted)
            return round(sum(v * w for v, w in weighted) / weight, 4) \
                if weight else 0.0

        def total_row(role, inst_rows, ds, wall, summary):
            # counts/bytes 精确求和；avg 加权；min/max/阈值来自实例行；
            # 分位一律取 role_summaries（hist<=p95 + digest 尾部合并值）。
            row = base_row(role, "TOTAL", "", ds)
            total = sum(r["total"] for r in inst_rows)
            fail = sum(r["fail"] for r in inst_rows)
            row["total"] = total
            row["success"] = sum(r["success"] for r in inst_rows)
            row["fail"] = fail
            row["fail_rate"] = (fail * 100.0 / total) if total else 0.0
            row["total_bytes"] = sum(r["total_bytes"] for r in inst_rows)
            row["wall_s"] = max((float(r.get("wall_s", 0) or 0)
                                 for r in inst_rows), default=wall)
            row["qps"] = sum(
                (float(r.get("success", 0) or 0) /
                 float(r.get("wall_s", 0) or 1))
                if float(r.get("wall_s", 0) or 0) > 0 else 0.0
                for r in inst_rows)
            row["throughput_mb_s"] = sum(
                float(r.get("throughput_mb_s", 0) or 0) for r in inst_rows)
            row["throughput_gb_s"] = sum(
                float(r.get("throughput_gb_s", 0) or 0) for r in inst_rows)
            for k in LATENCY_THRESHOLD_COLUMNS:
                row[k] = sum(int(r.get(k, 0) or 0) for r in inst_rows)
            row["min_ms"] = min(
                (float(r.get(k, 0) or 0) for r in inst_rows
                 for k in ("min_ms",)
                 if int(r.get("success", 0) or 0) > 0), default=0.0)
            row["max_ms"] = max(
                (float(r.get("max_ms", 0) or 0) for r in inst_rows),
                default=0.0)
            row["avg_ms"] = weighted_of(inst_rows, "avg_ms",
                                        weight_key="success")
            if not summary:
                raise RuntimeError(
                    "scenario CSV: reduced.json has no {} role summary for "
                    "{}; run finalize before writing the CSV".format(
                        role, ds))
            for k in ("p50_ms", "p90_ms", "p95_ms", "p99_ms", "p999_ms",
                      "p9999_ms"):
                v = summary.get(k)
                if v is None:
                    raise RuntimeError(
                        "scenario CSV: {} {} missing (finalize did not fill "
                        "the digest tail)".format(role, k))
                row[k] = round(float(v), 4)
            for k in ("qps", "fail_rate", "throughput_mb_s",
                      "throughput_gb_s"):
                row[k] = round(row[k], 2)
            return row

        unit_specs = []
        if is_kvtest and not is_pipeline:
            try:
                runs = build_runs(cfg)
            except Exception:                   # noqa: BLE001 - legacy cfg
                runs = None
            if runs is not None:
                for c, t, ds in runs:
                    unit = "c{}_t{}_{}".format(c, t, ds)
                    red = reduced.get(unit)
                    if red is None and ds in reduced:
                        unit = ds
                        red = reduced.get(ds)
                    if red is None:
                        raise RuntimeError(
                            "scenario CSV: no report/{}/reduced.json under "
                            "{} (the two-stage reduce did not finalize)"
                            .format(unit, local_log_dir))
                    unit_specs.append((unit, c, t, ds, red))
            else:
                for unit, red in sorted(reduced.items()):
                    ds = next(iter((red.get("sizes") or {})), unit)
                    unit_specs.append((unit, None, None, ds, red))
        else:
            for ds in data_size_list(cfg):
                red = reduced.get(ds)
                if red is None:
                    raise RuntimeError(
                        "scenario CSV: no report/{}/reduced.json under {} "
                        "(the two-stage reduce did not finalize)".format(
                            ds, local_log_dir))
                unit_specs.append((ds, None, None, ds, red))

        for unit_name, combo_c, combo_t, ds, red in unit_specs:
            blk = (red.get("sizes") or {}).get(ds) or {}
            summ = blk.get("role_summaries") or {}
            wanted = (("writer", "reader") if is_pipeline
                      else ("client",))
            insts = [it for it in (red.get("instances") or [])
                     if str(it.get("role")) in wanted]
            writer_rows, reader_rows, client_rows = [], [], []
            def _iid_of(x):
                v = x.get("iid")
                return int(v) if v is not None else -1

            for it in sorted(insts, key=lambda x: (
                    str(x.get("role")), _iid_of(x))):
                role = str(it.get("role"))
                iid = _iid_of(it)
                row = base_row(role, "i{}".format(iid),
                               str(it.get("node") or ""), ds,
                               combo_c=combo_c, combo_t=combo_t)
                fill_metrics(row, it)
                if role == "client":
                    if plan.get("role") == "reader":
                        fill_queue(row, it)
                    client_rows.append(row)
                elif role == "writer":
                    fill_notify(row, it)
                    writer_rows.append(row)
                else:
                    fill_queue(row, it)
                    row["verify_failures"] = int(
                        it.get("verify_failures") or 0)
                    reader_rows.append(row)
            rows.extend(client_rows)
            rows.extend(writer_rows)
            if writer_rows:
                row = total_row("writer", writer_rows, ds, duration,
                                summ.get("writer"))
                for k in ("notify_submitted", "notify_ok", "notify_fail"):
                    row[k] = sum(r.get(k, 0) for r in writer_rows)
                row["notify_avg_ms"] = weighted_of(
                    writer_rows, "notify_avg_ms", "notify_ok")
                row["notify_max_ms"] = max(
                    (r.get("notify_max_ms", 0) or 0 for r in writer_rows),
                    default=0)
                rows.append(row)
            rows.extend(reader_rows)
            if reader_rows:
                row = total_row("reader", reader_rows, ds, duration,
                                summ.get("reader"))
                row["verify_failures"] = sum(
                    r.get("verify_failures", 0) for r in reader_rows)
                row["queue_wait_avg_ms"] = weighted_of(
                    reader_rows, "queue_wait_avg_ms", "success")
                row["queue_wait_max_ms"] = max(
                    (r.get("queue_wait_max_ms", 0) or 0
                     for r in reader_rows), default=0)
                rows.append(row)
    else:
        def fill_basic_row(row, agg, op_label):
            row["operation"] = op_label
            row.update({k: agg[k] for k in (
                "total", "total_bytes", "wall_s", "throughput_mb_s", "throughput_gb_s",
                "ok", "fail", "qps", "fail_rate")})
            for key in LATENCY_SUMMARY_COLUMNS:
                row[key] = agg.get(key, 0)
            # throughput recomputed from this row's own bytes/wall so split
            # (mixed) rows never inherit combined SUMMARY bytes
            row["throughput_mb_s"] = (row["total_bytes"] / row["wall_s"] / 1024.0 ** 2) if row["wall_s"] > 0 else 0.0
            row["throughput_gb_s"] = (row["total_bytes"] / row["wall_s"] / 1024.0 ** 3) if row["wall_s"] > 0 else 0.0
            for k in ("avg_ms", "min_ms", "max_ms", "p50_ms", "p90_ms",
                      "p95_ms", "p99_ms", "p999_ms", "p9999_ms", "wall_s"):
                v = row.get(k)
                if v is not None and isinstance(v, float):
                    row[k] = round(v, 4)
            for k in ("throughput_mb_s", "throughput_gb_s",
                      "qps", "fail_rate", "total_bytes"):
                v = row.get(k)
                if v is not None and isinstance(v, float):
                    row[k] = round(v, 2)

        op_label = cfg.get("operation", "")
        batch_size = max(1, int(cfg.get("batch_size", 1)))
        put_iface = get_iface = None
        if "/" in op_label:
            put_iface, get_iface = op_label.split("/", 1)
        is_mixed = bool(put_iface and get_iface)
        primary = cfg.get("_primary_node") or cfg.get("client_node")
        topo = topo_of(primary)
        node_ip = ""
        if cluster and primary:
            try:
                node_ip = get_node(cluster, primary)["ip"]
            except (KeyError, RuntimeError):
                log("[WARN] report: unknown node {} in cluster; "
                    "keeping node name".format(primary))
                node_ip = primary
        warmup_duration = cfg.get("warmup", {}).get("duration", 0)
        # rows follow run order: outer data_size, inner params order —
        # identical to how run_basic_scenario executes the runs
        for c, t, ds in build_runs(cfg):
            path = os.path.join(local_log_dir, "{}.benchmark_c{}_t{}_{}.log".format(name, c, t, ds))
            if not os.path.exists(path) and not os.path.exists(
                    path + ".stats.json"):
                continue
            row_data_size_bytes = parse_data_size(ds)
            base_row_vals = {
                "scenario": cfg["scenario"],
                "work_mode": cfg.get("work_mode", cfg.get("mode", "")),
                "operation": op_label,
                "node": node_ip,
                "topology": topo,
                "protocol": cfg["protocol"],
                "num_clients": c,
                "num_threads": t,
                "data_size": ds,
                "key_count": cfg.get("key_count", ""),
                "batch_size": cfg.get("batch_size", "") if (op_label in ("put_batch", "get_batch") or
                                                            put_iface in ("put_batch",) or
                                                            get_iface in ("get_batch",)) else "",
                "put_ratio": cfg.get("put_ratio", "") if "/" in op_label else "",
                "duration": cfg.get("duration", ""),
                "warmup_duration": warmup_duration,
                "target_qps": cfg.get("target_qps") or "",
            }
            if is_mixed:
                # mixed must be split: put and get latencies are statistically
                # independent and are output as separate rows labelled with the
                # actual interface used on each side
                subs = ((put_iface, "put"), (get_iface, "get"))
                for iface, role in subs:
                    agg = parse_benchmark_log(path, op_filter=role)
                    row = dict(base_row_vals)
                    # parse bytes come from the combined SUMMARY; recompute per
                    # side counting successful ops with the side's interface
                    bp = batch_size if iface in ("put_batch", "get_batch") else 1
                    agg = dict(agg, total_bytes=int(agg["ok"] * bp * row_data_size_bytes))
                    fill_basic_row(row, agg, iface)
                    rows.append(row)
            else:
                agg = parse_benchmark_log(path)
                row = dict(base_row_vals)
                fill_basic_row(row, agg, op_label)
                rows.append(row)
    # kvtest×basic：单角色、每实例一行（B 口径：按实例看带宽/时延）。
    # BASIC 表头没有 role/instance/key_pool_size，投影时显式补齐。
    if is_kvtest and not is_pipeline:
        projected = []
        for r in rows:
            if str(r.get("instance")) == "TOTAL":
                continue
            p = {k: r.get(k, "") for k in BASIC_CSV_HEADER}
            p["num_clients"] = 1
            p["num_threads"] = r.get("num_threads", "")
            p["key_count"] = (r.get("key_count") or
                              r.get("key_pool_size") or "")
            projected.append(p)
        rows = projected

    if is_pipeline or (is_kvtest and cfg.get("scenario") == "pipeline"):
        write_rows = collapse_config_name(rows)
        # 表头与数据来源匹配：统一 reduced 路径 -> KVTEST；旧 stats 聚合回退
        # （历史 run 重建）-> 原 PIPELINE 表头。
        header = KVTEST_CSV_HEADER if _use_reduced else PIPELINE_CSV_HEADER
        with open(out_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=header)
            writer.writeheader()
            for row in write_rows:
                writer.writerow(row)
    else:
        with open(out_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=BASIC_CSV_HEADER)
            writer.writeheader()
            for row in rows:
                writer.writerow(row)
    return rows


# ---- _persist_effective_cfg ----
def _persist_effective_cfg(cfg, log_dir):
    """Persist the effective scenario config (inheritance resolved + runtime
    keys like _writer_count/_kvtest_key_pool) under logs/<cfg>/report/cfg.json
    so --rebuild-report can regenerate the CSVs from exactly the config the
    run-time CSV used. report/ is never removed by the intermediate cleanup,
    so the product survives successful runs. WARN-only."""
    try:
        rep = os.path.join(log_dir, "report")
        os.makedirs(rep, exist_ok=True)
        data = {k: v for k, v in (cfg or {}).items()
                if not str(k).startswith("__")}
        with open(os.path.join(rep, "cfg.json"), "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=1)
    except (OSError, TypeError, ValueError) as exc:
        log("[WARN] effective config persist failed for {}: {}".format(
            os.path.basename(log_dir.rstrip(os.sep)), exc))


# ---- _run_legacy_plots ----
def _run_legacy_plots(log_dir):
    """Legacy PNG plots (plot_latency.py) — --png compat switch, and the only
    per-request view for kvtest runs. Returns True when plotting succeeded."""
    plot_script = os.path.join(ROOT, "scripts", "plot_latency.py")
    # Plotting is 100% local. Cap the BLAS/OpenMP thread pools: OpenBLAS
    # pre-allocates one buffer per thread at import, which on Windows can
    # fail with "OpenBLAS error: Memory allocation still failed" when the
    # commit limit/pagefile is tight or Python is 32-bit.
    plot_env = dict(os.environ)
    for var in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS",
                "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
        plot_env[var] = "1"
    log("plotting locally on this machine (orchestrator): "
        "{} {} --log {}".format(sys.executable, plot_script, log_dir))
    try:
        proc = subprocess.run([sys.executable, plot_script, "--log", log_dir],
                              check=False, env=plot_env)
        if proc.returncode != 0:
            log("[WARN] auto-plot failed (rc={}); figures skipped - see the "
                "traceback above; if matplotlib is missing: pip install "
                "matplotlib".format(proc.returncode))
            return False
        return True
    except Exception as exc:
        log("[WARN] auto-plot failed: {}".format(exc))
        return False


# ---- _report_engine / _generate_reports（WARN-only wrapper）----
REPORT_ENGINES = ("python", "kvtest")


def _report_engine(cfg, explicit=None, mode_hint=None):
    """报表引擎标签（只标注产物来源，不决定报表形态）。"""
    eng = explicit or (cfg or {}).get("engine")
    if eng in REPORT_ENGINES:
        return eng
    return "kvtest" if mode_hint == "kvtest" else "python"


def _runtime_nodes(cfg):
    """运行期注入的部署节点数（cfg["_kvtest_nodes"]；缺失/非法为 0）。"""
    try:
        return int((cfg or {}).get("_kvtest_nodes") or 0)
    except (TypeError, ValueError):
        return 0


def _generate_reports(cfg, local_log_dir, flags, early_stop=False,
                      qps_target=0, launch_mode="single", mode="pipeline",
                      nodes=0, engine=None, scenario=None):
    """单元报表生成的 WARN-only 包装（失败只告警，不失败 run）。"""
    if getattr(flags, "no_report", False) or getattr(flags, "dry_run", False):
        return None
    if not nodes:                    # legacy report_kwargs 的 nodes 位
        nodes = _runtime_nodes(cfg)
    eng = _report_engine(cfg, engine, mode_hint=mode)
    explicit = (scenario if scenario in REPORT_SCENARIOS else
                (mode if mode in REPORT_SCENARIOS else None))
    sc = _report_scenario(cfg, explicit, eng)
    try:
        written = _generate_report_units(
            cfg, local_log_dir, flags, early_stop=early_stop,
            qps_target=qps_target, launch_mode=launch_mode, mode=sc,
            nodes=nodes, engine=eng)
        return written or None
    except Exception as exc:                       # noqa: BLE001
        log("[WARN] report generation failed: {}".format(exc))
        return None
