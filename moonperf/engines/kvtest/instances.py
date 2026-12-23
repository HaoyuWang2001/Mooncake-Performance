"""kvtest 引擎 · 每实例物理坐标与配置载荷（key pool / store targets / NUMA）。

在节点/工作单元绑定之后调用（pod 名已回填 processes[].node）：为每个实例
生产 artifact 目录、cfg_file/payload、QPS 拆分与启动前缀；launch 只消费，
不再决定命名。策略与 benchmark.py 现役实现一致。
"""
import base64
import json

from utils import log, log_detail, parse_size_bytes

from moonperf.engines.kvtest import config as kvtest_config
from moonperf.execution import capacity as capacity_mod
from moonperf.execution import numa as numa_mod


def store_targets(globals_cfg, cluster_session):
    """(metadata_server, master_server_address)（etcd 模式两者同 URI）。"""
    if str(globals_cfg.get("master_type", "") or "") == "etcd":
        eps = (cluster_session or {}).get("SETUP_ETCD_ENDPOINTS", "")
        if not eps:
            raise RuntimeError(
                "kvtest: master_type=etcd requires global.json etcd_endpoints")
        return eps, eps
    master = (cluster_session or {}).get("SETUP_MASTER_ADDR", "")
    if not master:
        raise RuntimeError(
            "kvtest: master_type=http requires global.json master_addr")
    metadata = ((cluster_session or {}).get("SETUP_METADATA_SERVER", "")
                or "http://{}/metadata".format(master))
    return metadata, master


def key_budget(globals_cfg, writer_count, ds_bytes, batch_size, ds_label):
    """每 writer 的键空间上限（store 有效容量 x ratio / 数据大小 / writers）。"""
    _a, _b, store, _src = capacity_mod.store_capacity_resolution(globals_cfg)
    if store is None:
        raise RuntimeError(
            "pipeline requires the store capacity to size the write key "
            "space: set global.json 'store_total_size' (e.g. \"20GB\") "
            "and/or set global.json 'master_metrics_url' to the master "
            "metrics endpoint (full URL including the port, e.g. "
            "http://<svc>.<ns>.svc.cluster.local:<port>/metrics)")
    ratio = _key_space_ratio(globals_cfg)
    usable = int(store * ratio)
    per = usable // (ds_bytes * writer_count) if ds_bytes and writer_count else 0
    if per < max(1, int(batch_size or 1)):
        raise RuntimeError(
            "pipeline key space too small: store {}B x {} / ({}B x {} "
            "writers) = {} keys < batch_size {}; the store is too small "
            "for this data size ({})".format(
                store, ratio, ds_bytes, writer_count, per,
                int(batch_size or 1), ds_label))
    return per


def _key_space_ratio(globals_cfg):
    raw = (globals_cfg.get("pipeline") or {}).get("key_space_ratio")
    if raw in (None, ""):
        return 0.9
    try:
        ratio = float(raw)
    except (TypeError, ValueError):
        raise RuntimeError(
            "pipeline.key_space_ratio must be a number in (0,1), got {!r}"
            .format(raw))
    if not (0.0 < ratio < 1.0):
        raise RuntimeError(
            "pipeline.key_space_ratio must be in (0,1), got {!r}".format(raw))
    return ratio


def key_pool(cfg, globals_cfg, plan, writer_count, ds_bytes, ds_label):
    """auto/0/正数语义（binary 要求 pool 是 num_threads x batch 的整数倍）。"""
    kv = cfg.get("kvtest", {}) or {}
    configured = kv.get("key_pool_size", "auto")
    batch = max(1, int(cfg.get("batch_size", 1) or 1))
    minimum = plan["writer_threads"] * batch
    if configured is None or str(configured).strip().lower() in ("", "auto"):
        per = key_budget(globals_cfg, writer_count, ds_bytes, batch, ds_label)
        pool = (per // minimum) * minimum
        if pool < minimum:
            raise RuntimeError(
                "kvtest key pool too small: store-derived budget {} keys "
                "cannot provide a multiple of num_threads x batch = {} "
                "(data size {})".format(per, minimum, ds_label))
        return pool
    raw = int(configured)
    if raw < 0:
        raise RuntimeError("kvtest key_pool_size must be auto or >= 0")
    if raw == 0:
        return 0
    if raw < minimum or raw % minimum:
        raise RuntimeError(
            "kvtest key_pool_size {} must be >= num_threads x batch = {} "
            "and divisible by it (binary requirement)".format(raw, minimum))
    return raw


def split_qps(per_node_qps, cpn, local):
    """每节点速率按实例整数拆分（105 分 2 -> 53 + 52）。"""
    total = max(0, int(per_node_qps))
    cpn = max(1, int(cpn))
    base, rem = divmod(total, cpn)
    return base + (1 if local < rem else 0)


def instance_dir(remote_log_dir, node, role, iid, port):
    """<pod_dir>/<role>_i<iid>_p<port>/（每进程产物严格隔离）。"""
    base = (remote_log_dir or "").rstrip("/")
    pod = (node or {}).get("_pod")
    if pod:
        base = "{}/{}".format(base, pod)
    return "{}/{}_i{}_p{}".format(base, role or "client", iid, port)


def host_of(cluster, worker):
    node = ((cluster or {}).get("nodes") or {}).get(worker) or {}
    return node.get("fabric_ip") or node.get("ip") or worker or ""


def _ensure_plan_fields(cfg, plan):
    """补齐 build_instance_config 需要的 plan 字段（basic/pipeline 同源）。"""
    writer_cfg = cfg.get("writer") or {}
    reader_cfg = cfg.get("reader") or {}
    base = plan.get("base") or {}
    plan.setdefault("writer_threads", max(
        1, int(writer_cfg.get("num_threads", 1) or 1)))
    plan.setdefault("reader_threads", int(reader_cfg.get("num_threads", 1) or 1))
    plan.setdefault("notify_count", int(cfg.get("notify_count", 1) or 1))
    plan.setdefault("notify_threads", int(writer_cfg.get("notify_threads", 1) or 1))
    plan.setdefault("notify_async", bool(writer_cfg.get("notify_async", False)))
    max_inflight = int(writer_cfg.get("notify_max_inflight", 256) or 256)
    plan.setdefault("notify_max_inflight", max_inflight)
    plan.setdefault("notify_queue_size", int(
        writer_cfg.get("notify_queue_size", max_inflight) or max_inflight))
    plan.setdefault("per_node_qps", base.get("per_node_qps"))
    if plan.get("per_node_qps") is None:
        plan["per_node_qps"] = (float(cfg.get("base_qps", 0) or 0)
                                * float(cfg.get("qps_multiple", 1) or 1))
    plan.setdefault("total_qps", base.get("total_qps"))


def _fmt_gib(n):
    if n is None:
        return "<unset>"
    return "{:.2f} GiB".format(n / 1024.0 ** 3)


def log_plan_summary(ctx, plan):
    """参数/键池摘要（对齐 legacy run_kvtest_scenario 的控制台行）。"""
    cfg = plan.get("cfg") or {}
    globals_cfg = ctx.get("globals") or {}
    _ensure_plan_fields(cfg, plan)
    sizes = [str(s) for s in (plan.get("sizes") or [])]
    writers = plan.get("writers") or []
    readers = plan.get("readers") or []
    n_nodes = int(plan.get("node_count") or 1)
    binary = (cfg.get("kvtest") or {}).get("binary", "mooncake_kvtest")
    warmup = 0.0
    if not (ctx.get("flags") or {}).get("no_warmup"):
        warmup = float((cfg.get("warmup") or {}).get("duration", 0) or 0)
    duration = float(cfg.get("duration", 30))
    timeout_s = int(plan.get("health_timeout_s") or 120)
    cluster = ctx.get("cluster") or {}
    is_k8s = cluster.get("_controller") is not None
    numa_bind = cfg.get("numa_bind")
    if numa_bind is None:
        numa_bind = globals_cfg.get("numa_bind")
    numa_bind = True if numa_bind is None else bool(numa_bind)
    if int(cfg.get("cpu_shard", 0) or 0) > 0:
        numa_bind = True
    if is_k8s:
        numa_bind = False
    log("[kvtest] params: N={} writers={} readers={} notify_count={} "
        "total_qps={} per_node_qps={} binary={} warmup={}s duration={}s "
        "health_timeout={}s sizes={} NUMA/bind={}".format(
            n_nodes, len(writers), len(readers),
            plan.get("notify_count"), int(plan.get("total_qps") or 0),
            plan.get("per_node_qps"), binary, warmup, duration, timeout_s,
            ",".join(sizes),
            ("off (container)" if is_k8s
             else ("on" if numa_bind else "off"))))
    if plan.get("role") or not writers:
        return
    _a, _b, _eff, src = capacity_mod.store_capacity_resolution(globals_cfg)
    for ds in sizes:
        pool = key_pool(cfg, globals_cfg, plan, len(writers),
                        parse_size_bytes(ds), ds)
        if pool == 0:
            log("key pool: {} unbounded per writer (key_pool_size=0)"
                .format(ds))
        else:
            log("key pool: {} {} keys/writer × {} writers = {} "
                "(capacity source={})".format(
                    ds, pool, len(writers),
                    _fmt_gib(len(writers) * pool * parse_size_bytes(ds)),
                    src))


def prepare_instances(ctx, plan, binder):
    """为 plan 的实例生产载荷/坐标（幂等；launch 只消费）。"""
    if plan.get("role") in ("writer", "reader"):
        return _prepare_basic_instances(ctx, plan, binder)
    cfg = plan.get("cfg") or {}
    globals_cfg = ctx.get("globals") or {}
    cluster_session = ctx.get("cluster_session") or {}
    cluster = ctx.get("cluster") or {}
    remote_log_dir = plan.get("remote_log_dir") or ""
    sizes = [str(s) for s in (plan.get("sizes") or [])]
    ds = sizes[0] if sizes else ""
    processes = [p for p in (plan.get("processes") or []) if p.get("role")]
    workers = plan.get("workers") or []
    for proc in processes:
        if not proc.get("node") and workers:
            slot = int(proc.get("slot", 0) or 0)
            proc["node"] = workers[slot % len(workers)]
    if not processes:
        return
    all_instances = [{"iid": int(p["iid"]), "port": int(p["port"]),
                      "role": p["role"],
                      "host": host_of(cluster, p.get("node"))}
                     for p in processes]
    _ensure_plan_fields(cfg, plan)
    plan["binary"] = (cfg.get("kvtest") or {}).get(
        "binary", "mooncake_kvtest")
    targets = store_targets(globals_cfg, cluster_session)
    writer_count = sum(1 for p in processes if p.get("role") == "writer")
    ds_bytes = parse_size_bytes(ds) if ds else 0
    pool = key_pool(cfg, globals_cfg, plan, writer_count, ds_bytes, ds)
    per_node_qps = plan.get("per_node_qps") or 0
    lhost = {}
    prepared = {}
    for proc in processes:
        role = proc["role"]
        iid, port = int(proc["iid"]), int(proc["port"])
        node = (cluster.get("nodes") or {}).get(proc.get("node")) or {}
        base = kvtest_config.artifact_base(plan.get("name") or "", iid, port, ds)
        inst_dir = instance_dir(remote_log_dir, node, role, iid, port)
        log_base = "{}/{}".format(inst_dir, base)
        cnt = lhost.get(proc.get("node"), 0)
        lhost[proc.get("node")] = cnt + 1
        proc["_lhost_port"] = int(
            (cfg.get("kvtest") or {}).get("local_port_base", 12345) or 12345) + cnt
        if role == "writer":
            cpn = int((cfg.get("writer") or {}).get("count_per_node", 1) or 1)
            proc["_qps"] = split_qps(per_node_qps, cpn,
                                     int(proc.get("local", 0) or 0))
        else:
            proc["_qps"] = 0
        prefix, cpus, numa_node = binder.bind(proc.get("node"))
        explicit = (numa_mod.explicit_k8s_node(cfg, proc, role)
                    if node.get("_pod") else None)
        if explicit is not None:
            prefix = "env KVTEST_NUMA_NODE={} ".format(explicit)
            numa_node = explicit
        proc.update({
            "_role": role, "_ds": ds, "_base": base,
            "_inst_dir": inst_dir, "_log_base": log_base,
            "_out_dir": "{}/kvtest_out/{}".format(inst_dir, base),
            "_cpu_affinity": cpus, "_numa_node": numa_node,
            "launch_prefix": prefix,
            "log": log_base + ".log",
            "cfg_file": log_base + ".json",
            "size": ds,
        })
        inst_cfg = kvtest_config.build_instance_config(
            cfg, globals_cfg, plan, proc, role, ds, pool, all_instances,
            targets, key_namespace=(ctx.get("flags") or {}).get(
                "parallel_ready_role"))
        proc["payload"] = base64.b64encode(
            json.dumps(inst_cfg).encode("utf-8")).decode("ascii")
        log_detail("[kvtest] i{} {} on {}: qps={} numa={} out={}".format(
            iid, role, proc.get("node"), proc["_qps"], numa_node,
            proc["_out_dir"]))
        prepared[(role, iid)] = {k: v for k, v in proc.items()
                                 if k.startswith("_") or k in (
                                     "payload", "launch_prefix", "log",
                                     "cfg_file", "size", "role")}
    # 同一实例在 processes / writers / readers / instances 多份副本中共用坐标
    for coll in ("processes", "writers", "readers", "instances"):
        for item in plan.get(coll) or []:
            role = item.get("role") or plan.get("role")
            iid = item.get("iid")
            if iid is None:
                continue
            vals = prepared.get((role, int(iid)))
            if vals:
                item.update(vals)
                item.setdefault("role", role)

def _basic_key_range(cfg, iid, count):
    """basic 单实例 key 区间（客户端间连续拆分，legacy 同款）。"""
    key_count = int(cfg.get("key_count", 1000) or 1000)
    if count < 1 or iid < 0 or iid >= count:
        raise RuntimeError(
            "kvtest basic instance iid={} outside 0..{}".format(iid, count - 1))
    if count > key_count:
        raise RuntimeError(
            "kvtest basic instances={} exceeds key_count={}".format(
                count, key_count))
    return (iid * key_count // count, (iid + 1) * key_count // count)


def _prepare_basic_instances(ctx, plan, binder):
    """basic（单角色受管实例）：mode=basic/role=client 载荷 + key 区间。

    每个实例自带 combo 信息（num_clients/num_threads/local/unit/size）：
    同一运行内多个 combo × data_size 的产物互相隔离（全局唯一 iid）。
    """
    cfg = plan.get("cfg") or {}
    globals_cfg = ctx.get("globals") or {}
    cluster_session = ctx.get("cluster_session") or {}
    cluster = ctx.get("cluster") or {}
    remote_log_dir = plan.get("remote_log_dir") or ""
    sizes = [str(s) for s in (plan.get("sizes") or [])]
    plan_role = plan["role"]
    processes = [p for p in (plan.get("processes") or []) if p.get("role")]
    workers = plan.get("workers") or []
    for proc in processes:
        if not proc.get("node") and workers:
            slot = int(proc.get("slot", 0) or 0)
            proc["node"] = workers[slot % len(workers)]
    if not processes:
        return
    plan["binary"] = (cfg.get("kvtest") or {}).get(
        "binary", "mooncake_kvtest")
    plan["key_count"] = int(cfg.get("key_count", 1000) or 1000)
    targets = store_targets(globals_cfg, cluster_session)
    total_count = len(processes)
    lhost = {}
    prepared = {}
    local_port_base = int(
        (cfg.get("kvtest") or {}).get("local_port_base", 12345) or 12345)
    for proc in processes:
        role = proc["role"]
        iid, port = int(proc["iid"]), int(proc["port"])
        ds = str(proc.get("size") or (sizes[0] if sizes else ""))
        node = (cluster.get("nodes") or {}).get(proc.get("node")) or {}
        base = kvtest_config.artifact_base(plan.get("name") or "", iid, port,
                                           ds)
        inst_dir = instance_dir(remote_log_dir, node, role, iid, port)
        log_base = "{}/{}".format(inst_dir, base)
        cnt = lhost.get(proc.get("node"), 0)
        lhost[proc.get("node")] = cnt + 1
        local = proc.get("local")
        lhost_slot = int(local) if local is not None else cnt
        proc["_lhost_port"] = local_port_base + lhost_slot
        prefix, cpus, numa_node = binder.bind(proc.get("node"))
        explicit = (numa_mod.explicit_k8s_node(cfg, proc, role)
                    if node.get("_pod") else None)
        if explicit is not None:
            prefix = "env KVTEST_NUMA_NODE={} ".format(explicit)
            numa_node = explicit
        count = int(proc.get("num_clients") or total_count)
        local_idx = int(local) if local is not None else iid
        key_start, key_end = _basic_key_range(cfg, local_idx, count)
        proc.update({
            "_role": role, "_ds": ds, "_base": base,
            "_inst_dir": inst_dir, "_log_base": log_base,
            "_out_dir": "{}/kvtest_out/{}".format(inst_dir, base),
            "_cpu_affinity": cpus, "_numa_node": numa_node,
            "launch_prefix": prefix,
            "log": log_base + ".log",
            "cfg_file": log_base + ".json",
            "size": ds,
            "key_start": key_start, "key_end": key_end,
            "role": "client",
        })
        proc["payload"] = base64.b64encode(json.dumps(
            kvtest_config.build_basic_instance_config(
                cfg, globals_cfg, proc, plan_role, ds, key_start, key_end,
                count, targets)).encode("utf-8")).decode("ascii")
        log_detail("[kvtest] i{} client on {}: keys=[{},{}) out={}".format(
            iid, proc.get("node"), key_start, key_end, proc["_out_dir"]))
        prepared[iid] = dict(proc)
    # 同一实例在 processes / writers / readers / instances 多份副本中共用坐标
    for coll in ("processes", "writers", "readers", "instances"):
        for item in plan.get(coll) or []:
            iid = item.get("iid")
            if iid is None:
                continue
            vals = prepared.get(int(iid))
            if vals:
                item.update(vals)

