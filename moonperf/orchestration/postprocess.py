"""B · 单个 workload 的后处理（后台单线程；只碰已回拉的本地产物 + 冻结视图）。

顺序：D.reduce（两阶段链或直通，D 内部自决）→ E.write_workload_report
（持久化 effective cfg → CSV（失败=该 workload 失败）→ render（WARN-only）
→ 离群点台账）。
"""


def post_process(report_ctx, workload, outcome):
    report_ctx["collector"].reduce(outcome.log_dir)
    outcome.rows = report_ctx["reporter"].write_workload_report(
        report_ctx, workload, outcome.log_dir,
        report_ctx["cluster_snapshot"], report_ctx["store_nodes"])
    return outcome
