"""basic 场景：单角色直连，一个 combo×size 单元。"""
from moonperf.scenarios import base

NAME = "basic"
ROLES = ()

# basic 配置面：共享键在顶层，引擎专属键只允许放 kvtest / python 块。
_REJECT_BLOCKS = ("writer", "reader", "client")
_ENGINE_ONLY_TOP_KEYS = (
    "binary", "binary_local", "port_base", "local_port_base",
    "verify_level", "verify_sample_bytes", "verify_sample_step_bytes",
    "verify_fail_op", "key_pool_size",
)


def _validate_shape(cfg):
    cfg = cfg or {}
    for blk in _REJECT_BLOCKS:
        if cfg.get(blk) is not None:
            raise base.ScenarioError(
                "basic 不再接受 {!r} 块：角色由顶层 operation 推导，"
                "运行矩阵写 params（每项 {{num_clients, num_threads}}）；"
                "引擎专属键放 kvtest / python 块".format(blk))
    for key in ("num_clients", "num_threads"):
        if key in cfg:
            raise base.ScenarioError(
                "basic 不接受顶层 {!r}：请写进 params 条目 "
                "({{num_clients, num_threads}})".format(key))
    for key in _ENGINE_ONLY_TOP_KEYS:
        if key in cfg:
            raise base.ScenarioError(
                "basic 引擎专属键 {!r} 必须放在 kvtest 块中 "
                "(kvtest.{{}})，顶层只放共享键".format(key))


def _parse_params(cfg):
    raw = (cfg or {}).get("params")
    if not isinstance(raw, list) or not raw:
        raise base.ScenarioError(
            "basic requires params: non-empty array of "
            "{{num_clients, num_threads}} entries (got {!r})".format(raw))
    combos = []
    seen = set()
    for p in raw:
        try:
            c = int(p["num_clients"])
            t = int(p["num_threads"])
        except (KeyError, TypeError, ValueError) as exc:
            raise base.ScenarioError(
                "params entries require num_clients/num_threads: {}".format(
                    exc))
        if c < 1 or t < 1:
            raise base.ScenarioError(
                "params entries require positive num_clients/num_threads "
                "(got {!r})".format(p))
        if (c, t) in seen:
            raise base.ScenarioError(
                "params contains duplicate combo num_clients={} "
                "num_threads={}".format(c, t))
        seen.add((c, t))
        combos.append((c, t))
    return combos


def plan(cfg, node_count=1):
    """Cross product of data_size (outer) x params (inner).

    Size is outer so the remote value.bin rebuild happens once per size.
    ``params`` is required for both engines; each entry is
    ``{num_clients, num_threads}``.
    """
    _validate_shape(cfg)
    sizes = base.data_size_list(cfg)
    role = single_role(cfg)
    combos = _parse_params(cfg)
    runs = [(c, t, ds) for ds in sizes for (c, t) in combos]
    target_qps = float((cfg or {}).get("target_qps") or 0)
    resource_plan = {
        "cfg": cfg,
        "node_count": node_count,
        "role": role,
        "sizes": sizes,
        "combos": combos,
        "runs": runs,
        "target_qps": target_qps,
        "total_qps": target_qps,
        "per_node_qps": target_qps,
    }
    return {
        "sizes": sizes,
        "combos": combos,
        "runs": runs,
        "role": role,
        "cfg": cfg,
        "node_count": node_count,
        "base": resource_plan,
    }


def runs(cfg):
    return plan(cfg)["runs"]

# basic 是单角色场景：operation 决定唯一角色（不涉及引擎名）。
WRITER_OPS = frozenset({
    "put", "put_batch", "put_from", "upsert", "upsert_from",
    "batch_upsert_from", "setStringView", "batchUpsertFrom", "mSet",
    "upsertFrom", "remove", "del",
})
READER_OPS = frozenset({
    "get", "get_batch", "get_into", "get_buffer", "batch_get_buffer",
    "batchGetBuffer", "mGet", "getBuffer", "exist", "isExist",
})


def single_role(cfg):
    """The one role a basic run exercises, decided by ``operation``."""
    op = (cfg or {}).get("operation")
    if op in WRITER_OPS:
        return "writer"
    if op in READER_OPS:
        return "reader"
    raise base.ScenarioError(
        "basic requires operation in writer/reader sets (got {!r})".format(op))


def unit_of(path):
    size, c, t = base.parse_unit(path)
    sz = size or "all"
    if c is None:
        return (("size", sz), sz, sz, c, t, size)
    return (("basic", c, t, sz),
            "c{}_t{}_{}".format(c, t, sz),
            "c{}×t{}{}".format(c, t, " · " + size if size else ""),
            c, t, size)
