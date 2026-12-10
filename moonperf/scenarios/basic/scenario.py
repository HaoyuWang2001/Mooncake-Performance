"""basic 场景：单角色直连，一个 combo×size 单元。"""
from moonperf.scenarios import base

NAME = "basic"
ROLES = ()


def plan(cfg, node_count=1):
    """Cross product of data_size (outer) x params (inner).

    Size is outer so the remote value.bin rebuild happens once per size.

    Instance form (``operation`` declared -> single role, e.g. the kvtest
    client) has a fixed topology (count_per_node x N nodes, num_threads from
    the role block): ``params`` is a batch-scan concept and may be omitted.
    Python batch runs keep requiring an explicit run matrix.
    """
    sizes = base.data_size_list(cfg)
    role = None
    if (cfg.get("operation")
            or (cfg.get("writer") or {}).get("operation")
            or (cfg.get("reader") or {}).get("operation")):
        role = single_role(cfg)
    params = cfg.get("params") or []
    combos = []
    for p in params:
        try:
            combos.append((int(p["num_clients"]), int(p["num_threads"])))
        except (KeyError, TypeError, ValueError) as exc:
            raise base.ScenarioError(
                "params entries require num_clients/num_threads: {}".format(
                    exc))
    if not combos:
        if role is None:
            raise base.ScenarioError(
                "params resolved to an empty run matrix")
        role_cfg = (cfg.get("writer") if role == "writer"
                    else cfg.get("reader")) or {}
        combos = [(int(role_cfg.get("count_per_node", 1) or 1),
                   int(role_cfg.get("num_threads", 1) or 1))]
    # 资源拓扑（引擎适配用）：与 pipeline 计划同形。client 块不属于唯一
    # split 拓扑（kvtest 可能携带），构造时剔除。
    from moonperf.scenarios.pipeline import scenario as _pipeline
    cfg_for_base = dict(cfg)
    cfg_for_base.pop("client", None)
    resource_plan = _pipeline.plan(cfg_for_base, node_count)
    return {
        "sizes": sizes,
        "combos": combos,
        "runs": [(c, t, ds) for ds in sizes for (c, t) in combos],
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
    if not op:
        op = ((cfg or {}).get("writer") or {}).get("operation") or \
            ((cfg or {}).get("reader") or {}).get("operation")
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
