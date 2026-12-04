"""basic 场景：单角色直连，一个 combo×size 单元。"""
from moonperf.scenarios import base

NAME = "basic"
ROLES = ()


def plan(cfg, node_count=1):
    """Cross product of data_size (outer) x params (inner).

    Size is outer so the remote value.bin rebuild happens once per size.
    """
    sizes = base.data_size_list(cfg)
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
        raise base.ScenarioError("params resolved to an empty run matrix")
    return {
        "sizes": sizes,
        "combos": combos,
        "runs": [(c, t, ds) for ds in sizes for (c, t) in combos],
    }


def runs(cfg):
    return plan(cfg)["runs"]


def unit_of(path):
    size, c, t = base.parse_unit(path)
    sz = size or "all"
    if c is None:
        return (("size", sz), sz, sz, c, t, size)
    return (("basic", c, t, sz),
            "c{}_t{}_{}".format(c, t, sz),
            "c{}×t{}{}".format(c, t, " · " + size if size else ""),
            c, t, size)
