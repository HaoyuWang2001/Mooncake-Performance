"""kvtest 引擎的计划适配：在 pipeline 负载计划上做 split-pod 进程拆分。

引擎模块不感知场景名/部署名：调用方传入场景产出的 base plan。``client``
块 = 每个 client pod 内一个 writer + 一个 reader 进程（split，唯一拓扑）；
没有 ``client`` 块时保持 writer/reader 分离部署。
"""


def _warn(msg):
    try:
        from utils import log
        log(msg)
    except Exception:
        pass


def adapt_plan(cfg, plan, node_count=1):
    client_cfg = cfg.get("client", {}) or {}
    writer_cfg = cfg.get("writer", {}) or {}
    reader_cfg = cfg.get("reader", {}) or {}
    plan = dict(plan)
    plan["writers"] = [dict(w) for w in plan.get("writers") or []]
    plan["readers"] = [dict(r) for r in plan.get("readers") or []]
    plan["writer_threads"] = max(1, int(writer_cfg.get("num_threads", 1) or 1))
    if client_cfg:
        if "process_mode" in client_cfg:
            _warn("[WARN] kvtest client.process_mode 已删除（固定 split，"
                  "同 pod 内 writer/reader 两个进程）；忽略配置值 {}"
                  .format(client_cfg.get("process_mode")))
        writer_base = int(writer_cfg.get("port_base", 9101))
        reader_base = int(reader_cfg.get("port_base", 9201))
        if writer_base == reader_base:
            raise RuntimeError(
                "kvtest split requires different writer.port_base "
                "and reader.port_base")
        c_cpn = int(client_cfg.get("count_per_node", 1))
        c_base = int(client_cfg.get("port_base", 9301))
        clients = []
        for slot in range(node_count):
            for local in range(c_cpn):
                clients.append({"id": len(clients), "slot": slot,
                                "local": local, "port": c_base + local})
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
        per_client_qps = (plan["per_node_qps"] / c_cpn) if c_cpn \
            else plan["per_node_qps"]
        plan.update({
            "split_pod": True,
            "process_mode": "split",
            "clients": clients,
            "writers": writers,
            "readers": readers,
            "per_writer_qps": per_client_qps,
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


def single_role_plan(cfg, base_plan, role):
    """basic 单角色：只保留一种角色的实例（writer 或 reader）。"""
    if role not in ("writer", "reader"):
        raise RuntimeError("single_role_plan role must be writer|reader")
    source = (base_plan.get("writers") if role == "writer"
              else base_plan.get("readers")) or []
    instances = []
    for i, entry in enumerate(source):
        row = dict(entry)
        row["iid"] = i
        instances.append(row)
    plan = dict(base_plan)
    plan["writer_threads"] = max(1, int(
        (cfg.get("writer") or {}).get("num_threads", 1) or 1))
    plan["reader_threads"] = int(
        (cfg.get("reader") or {}).get("num_threads", 1) or 1)
    plan.update({
        "role": role,
        "instances": instances,
        "process_mode": "single",
        "split_pod": False,
        "clients": [],
        "writers": instances if role == "writer" else [],
        "readers": instances if role == "reader" else [],
    })
    if role == "writer":
        plan["notify_count"] = 0
    return plan
