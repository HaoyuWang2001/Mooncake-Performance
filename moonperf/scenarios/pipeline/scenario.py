"""pipeline 场景：writer → notify → reader，单元 = data_size。"""
from moonperf.scenarios import base

NAME = "pipeline"
ROLES = ("writer", "reader")


def plan(cfg, node_count=1):
    """Derive the writer/reader process plan (cluster-oriented).

    Both roles start ``count_per_node`` processes on EVERY node:
      writer total = writer.count_per_node * N
      reader pool  = reader.count_per_node * N
    Per-node write QPS = base_qps * qps_multiple, split across writers;
    cluster total = per-node QPS * N.  Ports number per node.
    """
    if cfg.get("params") is not None and cfg.get("scenario") == "pipeline":
        raise base.ScenarioError(
            "pipeline 不接受 params（basic 专属）：pipeline 拓扑由 writer/reader "
            "块决定（count_per_node / num_threads / port_base）")
    writer_cfg = cfg.get("writer", {}) or {}
    reader_cfg = cfg.get("reader", {}) or {}
    if cfg.get("client"):
        raise base.ScenarioError(
            "pipeline 不再支持 client 块（dual 模式已移除，Q29）：单 pod 双进程"
            "请用 writer_and_reader_in_one_pod=true（writer/reader 的 "
            "count_per_node 必须相等）；writer/reader 各自独立 pod 时去掉该键")
    w_cpn = int(writer_cfg.get("count_per_node", 1))
    r_cpn = int(reader_cfg.get("count_per_node", 1))
    w_base = int(writer_cfg.get("port_base", 9101))
    r_base = int(reader_cfg.get("port_base", 9201))
    base_qps = float(cfg.get("base_qps", 0))
    qps_multiple = float(cfg.get("qps_multiple", 1))
    per_node_qps = base_qps * qps_multiple
    total_qps = per_node_qps * node_count
    notify_async = writer_cfg.get("notify_async", False)
    if not isinstance(notify_async, bool):
        raise base.ScenarioError("writer.notify_async must be a JSON boolean")
    notify_max_inflight = int(writer_cfg.get("notify_max_inflight", 256))
    if notify_max_inflight < 1:
        raise base.ScenarioError(
            "writer.notify_max_inflight must be >= 1")
    notify_queue_size = int(writer_cfg.get("notify_queue_size",
                                           notify_max_inflight))
    if notify_queue_size < 1:
        raise base.ScenarioError("writer.notify_queue_size must be >= 1")
    writers = []
    readers = []
    for slot in range(node_count):
        for local in range(w_cpn):
            writers.append({"gid": len(writers) + 1, "slot": slot,
                            "local": local, "port": w_base + local})
        for local in range(r_cpn):
            readers.append({"index": len(readers), "slot": slot,
                            "local": local, "port": r_base + local})
    per_writer_qps = (per_node_qps / w_cpn) if w_cpn else per_node_qps
    return {
        "writers": writers,
        "readers": readers,
        "total_qps": total_qps,
        "per_node_qps": per_node_qps,
        "per_writer_qps": per_writer_qps,
        "notify_count": int(cfg.get("notify_count", 1)),
        "notify_threads": int(writer_cfg.get("notify_threads", 1)),
        "notify_async": notify_async,
        "notify_max_inflight": notify_max_inflight,
        "notify_queue_size": notify_queue_size,
        "reader_threads": int(reader_cfg.get("num_threads", 1)),
        "writer_port_base": w_base,
        "reader_port_base": r_base,
        "cfg": cfg,
        "node_count": node_count,
    }


def runs(cfg):
    """pipeline sweeps data_size only (one unit per size)."""
    return list(base.data_size_list(cfg))


def unit_of(path):
    size, c, t = base.parse_unit(path)
    sz = size or "all"
    return (("size", sz), sz, sz, c, t, size)
