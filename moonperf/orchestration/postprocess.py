"""B · 单个 workload 的后处理【流程待调整】。

当前：reduce（D）→ 出本 workload 的报表（E）。后处理在后台执行，
与后续 workload 的部署/收尾重叠。
"""


def post_process(ctx, workload, outcome):
    ctx["collector"].reduce(outcome["log_dir"])
    rows = ctx["reporter"].write_workload_report(
        ctx, workload, outcome["log_dir"],
        ctx["cluster_snapshot"], ctx["store_nodes"])
    outcome["rows"] = rows
    return outcome
