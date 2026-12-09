"""C 层 · store 容量探测与有效容量解析（run 级准备）。

探测链复用 ``remove_keys`` 的 master 指标原语（k8s: controller 直连 curl →
master pod exec 兜底；ssh: 直连 GET → 首节点 curl 兜底）。本模块只负责
「探测 + 解析 + 归并」：

- B = master Prometheus 指标里的 store 总容量（探测值）；
- A = global.json ``store_total_size``（运维预算）；
- 有效容量 = min(A, B)（单一来源时取该来源；都没有则 None）。

不出现引擎实现或场景逻辑。
"""
from utils import log, log_detail, parse_size_bytes

from moonperf.execution import remove_keys as _probe

_STORE_METRICS = (
    "segment_total_capacity_bytes",
    "segment_allocated_bytes",
    "master_total_capacity_bytes",
    "master_allocated_bytes",
    "mooncake_vsegment_logical_capacity_bytes",
    "mooncake_vsegment_logical_free_bytes",
)


def discover_store_capacity(cluster, globals_cfg):
    """探测 master 指标并记录 store 总容量（B）；失败只 WARN。"""
    url = (globals_cfg.get("master_metrics_url") or "").strip()
    if "master_metrics_port" in globals_cfg:
        log("[WARN] global.json master_metrics_port is deprecated and "
            "ignored; include the port in master_metrics_url instead")
    text, source = _probe._fetch_master_metrics_text(cluster, globals_cfg)
    if not text:
        why = ("master_metrics_url not set in global.json" if not url
               else "master metrics unreachable at {}".format(url))
        log("[WARN] store capacity probe failed ({}); pipeline scenarios "
            "require a store capacity and will FAIL — set global.json "
            "store_total_size manually and/or fix master_metrics_url "
            "(full URL incl. port)".format(why))
        return None
    vals = _probe._parse_prometheus_metrics(text)
    if not any(k in vals for k in _STORE_METRICS):
        log("[WARN] store capacity probe: no known capacity gauges from {} "
            "(got {} metric names); set store_total_size manually".format(
                source, len(vals)))
        return None
    printed = []
    for k in _STORE_METRICS:
        t = _probe._metric_total(vals, k)
        if t is None:
            continue
        n_series = len(vals[k])
        printed.append("{}{}={}".format(
            k, " ({} series summed)".format(n_series) if n_series > 1 else "",
            _probe._fmt_gib(t)))
    log_detail("store metrics ({}): {}".format(source, ", ".join(printed)))
    total = _probe._metric_total(vals, "master_total_capacity_bytes")
    if total is None:
        total = _probe._metric_total(vals, "segment_total_capacity_bytes")
    if not total:
        total = _probe._metric_total(
            vals, "mooncake_vsegment_logical_capacity_bytes")
    if not total:
        log("[WARN] store capacity probe: total capacity gauge missing in "
            "{}; set store_total_size manually".format(source))
        return None
    globals_cfg["_store_total_auto"] = int(total)
    allocated = _probe._metric_total(vals, "segment_allocated_bytes")
    if allocated is None:
        allocated = _probe._metric_total(vals, "master_allocated_bytes")
    free = (total - allocated) if allocated is not None else None
    globals_cfg["_store_free_auto"] = int(free) if free is not None else None
    log_detail("store capacity (probed): total={}{}".format(
        _probe._fmt_gib(total),
        "" if free is None else ", free={}".format(_probe._fmt_gib(free))))
    return int(total)


def store_capacity_resolution(globals_cfg):
    """有效容量解析：A=配置预算、B=探测总量，返回 (A, B, eff, 来源标签)。"""
    a = None
    v = globals_cfg.get("store_total_size")
    if v not in (None, "", 0):
        a = parse_size_bytes(v)
    b = globals_cfg.get("_store_total_auto")
    b = int(b) if b else None
    if a is not None and b is not None:
        return a, b, min(a, b), "min(configured,probed)"
    if a is not None:
        return a, b, a, "configured"
    if b is not None:
        return a, b, b, "probed"
    return None, None, None, "none"


def log_store_capacity(globals_cfg):
    """打印探测/配置/实际使用容量（两行，与 legacy 对齐）。"""
    a, b, eff, _src = store_capacity_resolution(globals_cfg)
    free = globals_cfg.get("_store_free_auto")
    log("store mem: [探测] total={} available={}; [配置]use={}".format(
        _probe._fmt_gib(b), _probe._fmt_gib(free), _probe._fmt_gib(a)))
    log("store mem: 本测试实际将使用容量={}".format(
        _probe._fmt_gib(eff)))
