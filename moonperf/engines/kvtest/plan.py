"""kvtest 引擎的计划适配：pipeline 负载的进程/拓扑补齐。

拓扑由必填配置键 ``writer_and_reader_in_one_pod`` 显式选择（标准值 true）：

- ``true``：单 pod 双进程——每个 client pod 内 1 个 writer + 1 个 reader，
  ``writer.count_per_node`` 与 ``reader.count_per_node`` 必须严格相等；
- ``false``：writer / reader 各自独立的进程组。

缺省会显式报错（不静默回退）。Q29 删除的 dual（w/r 同一**进程**）保持
删除；旧 ``client`` 块不再被解释（显式报错，指向新开关）。
"""


def _one_pod(cfg):
    return bool((cfg or {}).get("writer_and_reader_in_one_pod"))


def _require_knob(cfg):
    if "writer_and_reader_in_one_pod" not in cfg:
        raise RuntimeError(
            "kvtest pipeline 必须显式给出 writer_and_reader_in_one_pod"
            "（true|false；标准值 true）：单 pod 双进程=true，"
            "writer/reader 各自独立 pod=false")
    value = cfg.get("writer_and_reader_in_one_pod")
    if not isinstance(value, bool):
        raise RuntimeError(
            "writer_and_reader_in_one_pod must be a JSON boolean "
            "(got {!r})".format(value))
    return value


def adapt_plan(cfg, plan, node_count=1):
    writer_cfg = cfg.get("writer", {}) or {}
    reader_cfg = cfg.get("reader", {}) or {}
    plan = dict(plan)
    plan["writers"] = [dict(w) for w in plan.get("writers") or []]
    plan["readers"] = [dict(r) for r in plan.get("readers") or []]
    plan["writer_threads"] = max(1, int(writer_cfg.get("num_threads", 1) or 1))
    if cfg.get("client"):
        raise RuntimeError(
            "kvtest: client 块已移除（Q29）：单 pod 双进程改用 "
            "writer_and_reader_in_one_pod=true（writer/reader 的 "
            "count_per_node 必须相等）；各自独立 pod 时用 false")
    _require_knob(cfg)
    if _one_pod(cfg):
        c_cpn = int(writer_cfg.get("count_per_node", 1) or 1)
        r_cpn = int(reader_cfg.get("count_per_node", 1) or 1)
        if c_cpn < 1 or r_cpn < 1:
            raise RuntimeError(
                "writer_and_reader_in_one_pod requires count_per_node >= 1 "
                "(writer={}, reader={})".format(c_cpn, r_cpn))
        if c_cpn != r_cpn:
            raise RuntimeError(
                "writer_and_reader_in_one_pod requires "
                "writer.count_per_node == reader.count_per_node "
                "(got {} vs {})".format(c_cpn, r_cpn))
        writer_base = int(writer_cfg.get("port_base", 9101))
        reader_base = int(reader_cfg.get("port_base", 9201))
        if writer_base == reader_base:
            raise RuntimeError(
                "writer_and_reader_in_one_pod requires different "
                "writer.port_base and reader.port_base (got {} for both)"
                .format(writer_base))
        clients = []
        for slot in range(node_count):
            for local in range(c_cpn):
                clients.append({"id": len(clients), "slot": slot,
                                "local": local})
        writers = []
        readers = []
        for index, client in enumerate(clients):
            writer = dict(client)
            writer.update({
                "iid": index,
                "pair_index": index,
                "port": writer_base + client["local"],
            })
            reader = dict(client)
            reader.update({
                "iid": len(clients) + index,
                "pair_index": index,
                "port": reader_base + client["local"],
            })
            writers.append(writer)
            readers.append(reader)
        per_node_qps = plan.get("per_node_qps")
        if per_node_qps is None:
            # B 层场景计划把 QPS 放在 base 里；旧版顶层字段仅作兼容。
            per_node_qps = (plan.get("base") or {}).get("per_node_qps")
        if per_node_qps is None:
            per_node_qps = (float(cfg.get("base_qps", 0) or 0)
                            * float(cfg.get("qps_multiple", 1) or 1))
        per_pair_qps = (per_node_qps / c_cpn) if c_cpn else per_node_qps
        plan.update({
            "split_pod": True,
            "process_mode": "split",
            "clients": clients,
            "writers": writers,
            "readers": readers,
            "per_writer_qps": per_pair_qps,
            "writer_port_base": writer_base,
            "reader_port_base": reader_base,
        })
    else:
        plan["process_mode"] = "separate"
        base = len(plan["writers"])
        for i, w in enumerate(plan["writers"]):
            w["iid"] = i
        for r in plan["readers"]:
            r["iid"] = base + r["index"]
    return plan


def _basic_combos(cfg):
    """basic params（{num_clients, num_threads} 列表）→ [(c, t), ...]。"""
    raw = (cfg or {}).get("params")
    if not isinstance(raw, list) or not raw:
        raise RuntimeError(
            "basic requires params: non-empty array of "
            "{{num_clients, num_threads}} entries (got {!r})".format(raw))
    combos = []
    seen = set()
    for p in raw:
        try:
            c = int(p["num_clients"])
            t = int(p["num_threads"])
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError(
                "params entries require num_clients/num_threads: {}".format(
                    exc))
        if c < 1 or t < 1:
            raise RuntimeError(
                "params entries require positive num_clients/num_threads "
                "(got {!r})".format(p))
        if (c, t) in seen:
            raise RuntimeError(
                "params contains duplicate combo num_clients={} "
                "num_threads={}".format(c, t))
        seen.add((c, t))
        combos.append((c, t))
    return combos


def single_role_plan(cfg, base_plan, role):
    """basic 单角色：按 params 矩阵展开 windows（单主机多实例）。

    每个 run (c, t, ds) = 一个 window：c 个实例（单节点/单 pod 内），每实例
    t 线程；HTTP 端口 ``kvtest.port_base + local``、本地传输端口在
    prepare 阶段按 ``local_port_base + local`` 生成。
    """
    if _one_pod(cfg):
        raise RuntimeError(
            "writer_and_reader_in_one_pod 只适用于 pipeline 多角色模式"
            "（basic 是单角色）")
    if role not in ("writer", "reader"):
        raise RuntimeError("single_role_plan role must be writer|reader")
    base = dict(base_plan or {})
    kv = (cfg or {}).get("kvtest", {}) or {}
    port_base = int(kv.get("port_base", 9101) or 9101)
    sizes = [str(s) for s in (base.get("sizes")
                              or (cfg or {}).get("data_size") or [])]
    combos = base.get("combos") or _basic_combos(cfg)
    combos = [(int(c), int(t)) for c, t in combos]
    runs = base.get("runs") or [(c, t, ds) for ds in sizes
                                for (c, t) in combos]
    runs = [(int(c), int(t), str(ds)) for c, t, ds in runs]
    instances = []
    windows = []
    iid = 0
    for ri, (c, t, ds) in enumerate(runs):
        unit = "c{}_t{}_{}".format(c, t, ds)
        iids = []
        for local in range(c):
            instances.append({
                "iid": iid,
                "local": local,
                "slot": 0,
                "port": port_base + local,
                "num_clients": c,
                "num_threads": t,
                "size": ds,
                "run_index": ri,
                "unit": unit,
            })
            iids.append(iid)
            iid += 1
        windows.append({
            "run_index": ri, "size": ds,
            "num_clients": c, "num_threads": t,
            "unit": unit, "iids": iids,
        })
    plan = dict(base)
    plan["writer_threads"] = max(1, int(
        (cfg.get("writer") or {}).get("num_threads", 1) or 1))
    plan["reader_threads"] = int(
        (cfg.get("reader") or {}).get("num_threads", 1) or 1)
    plan.update({
        "role": role,
        "instances": instances,
        "windows": windows,
        "sizes": sizes,
        "combos": combos,
        "runs": runs,
        "process_mode": "single",
        "split_pod": False,
        "clients": [],
        "writers": instances if role == "writer" else [],
        "readers": instances if role == "reader" else [],
    })
    plan.setdefault("notify_count", 0)
    if role == "writer":
        plan["notify_count"] = 0
    return plan
