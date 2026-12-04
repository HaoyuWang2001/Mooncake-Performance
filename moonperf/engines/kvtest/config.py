"""kvtest 引擎的产物约定与每实例配置构造。

- 操作名映射（pipeline 风格 -> C++ 原生 metric 名）；
- 紧凑产物前缀（避免 k8s pod 名拼进路径超过 Windows MAX_PATH）；
- 每实例 mooncake_kvtest JSON（store/notify/线程预算）。
"""
import hashlib

from utils import parse_size_bytes

WRITER_OPS = {
    "put": "upsert",
    "upsert": "upsert",
    "setStringView": "upsert",
    "put_batch": "batch_upsert_from",
    "batch_upsert_from": "batch_upsert_from",
    "batchUpsertFrom": "batch_upsert_from",
    "mSet": "batch_upsert_from",
    "put_from": "upsert_from",
    "upsert_from": "upsert_from",
    "upsertFrom": "upsert_from",
    "remove": "remove",
    "del": "remove",
}
READER_OPS = {
    "get": "get_buffer",
    "get_batch": "batch_get_buffer",
    "batch_get_buffer": "batch_get_buffer",
    "batchGetBuffer": "batch_get_buffer",
    "mGet": "batch_get_buffer",
    "get_into": "get_buffer",
    "get_buffer": "get_buffer",
    "getBuffer": "get_buffer",
    "exist": "exist",
    "isExist": "exist",
}


def artifact_prefix(cfg_name):
    """Short, stable per-config prefix for remote/local artifacts."""
    digest = hashlib.sha1(cfg_name.encode("utf-8")).hexdigest()[:10]
    return "kv" + digest


def artifact_base(cfg_name, iid, port, data_size):
    return "{}.i{}_p{}.kvtest_{}".format(
        artifact_prefix(cfg_name), iid, port, data_size)


def writer_operation(cfg):
    return ((cfg.get("writer", {}) or {}).get("operation") or "upsert_from")


def reader_operation(cfg):
    return ((cfg.get("reader", {}) or {}).get("operation") or "get_buffer")


def build_instance_config(cfg, globals_cfg, plan, entry, role, ds_label,
                          key_pool, all_instances, store_targets,
                          key_namespace=None):
    """Per-instance mooncake_kvtest JSON.

    ``__FABRIC_IP__`` / ``__UB_DEVICE__`` are late-bound by run_kvtest.sh
    (per-pod values resolved at runtime from env.sh).  ``store_targets`` is
    ``(metadata_server, master_addr)`` resolved by the caller (engine module
    does not read global/cluster configs itself).
    """
    kv = cfg.get("kvtest", {}) or {}
    writer_threads = plan["writer_threads"]
    metadata_server, master_addr = store_targets
    writer_op = WRITER_OPS[writer_operation(cfg)]
    reader_op = READER_OPS[reader_operation(cfg)]
    rpc_port_offset = int(kv.get("notify_rpc_port_offset", 10000) or 10000)
    notify_rpc_port = int(entry["port"]) + rpc_port_offset
    if not 0 < notify_rpc_port <= 65535:
        raise RuntimeError(
            "kvtest notify RPC port {} is invalid (HTTP port {} + offset {})"
            "".format(notify_rpc_port, entry["port"], rpc_port_offset))
    return {
        "mode": "pipeline",
        "instance_id": entry["iid"],
        "listen_port": entry["port"],
        "notify_rpc_port": notify_rpc_port,
        "notify_rpc_threads": int(kv.get("notify_rpc_threads", 4) or 4),
        "role": role,
        "pipeline": [writer_op],
        "notify_pipeline": [reader_op],
        "target_qps": max(0, int(entry.get("_qps", 0) or 0)),
        "num_threads": writer_threads,
        "num_total_threads": writer_threads + plan["reader_threads"],
        "notify_threads": plan["notify_threads"],
        "notify_rpc_connections_per_peer": int(
            kv.get("notify_rpc_connections_per_peer", 4) or 4),
        "notify_rpc_reuse_limit": int(
            kv.get("notify_rpc_reuse_limit", 4)),
        "notify_rpc_timeout_ms": int(
            kv.get("notify_rpc_timeout_ms", 3000) or 3000),
        "notify_count": plan["notify_count"],
        "batch_keys_count": max(1, int(cfg.get("batch_size", 1) or 1)),
        "key_pool_size": key_pool,
        "key_prefix": "mooncake_kvtest_" + (
            "{}_".format(key_namespace) if key_namespace else ""),
        "warmup_key_prefix": "mooncake_kvtest_warmup_" + (
            "{}_".format(key_namespace) if key_namespace else ""),
        "notify_queue_max": int(kv.get("notify_queue_max", 8192) or 8192),
        "enable_jitter": bool(kv.get("enable_jitter", True)),
        "start_paused": True,
        "data_sizes": [ds_label],
        "metrics_interval_ms": 0,
        "output_dir": entry["_out_dir"],
        "cpu_affinity": entry.get("_cpu_affinity", ""),
        "verify_level": kv.get("verify_level", "size"),
        "verify_sample_bytes": kv.get("verify_sample_bytes", "4KB"),
        "verify_sample_step_bytes": kv.get("verify_sample_step_bytes", "1MB"),
        "verify_fail_op": bool(kv.get("verify_fail_op", False)),
        "nodes": [
            {"host": i["host"], "port": i["port"],
             "notify_rpc_port": int(i["port"]) + rpc_port_offset,
             "instance_id": i["iid"], "role": i["role"]}
            for i in all_instances
        ],
        "store": {
            "local_hostname": "__FABRIC_IP__:{}".format(
                entry.get("_lhost_port", 12345)),
            "metadata_server": metadata_server,
            "global_segment_size": 0,
            "local_buffer_size": int(parse_size_bytes(
                globals_cfg.get("local_buffer_size", 8589934592))),
            "protocol": cfg["protocol"],
            "rdma_devices": "__UB_DEVICE__",
            "master_server_address": master_addr,
            "tenant_id": globals_cfg.get("tenant_id", "default"),
            "replica_num": max(1, int(kv.get("replica_num", 1) or 1)),
        },
    }
