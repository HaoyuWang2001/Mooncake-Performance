"""E 层 · 报表：接口定义（空实现）。只读 reduced.json。

约束：全部输入来自参数（不读 env / 时钟 / 模块全局）；相同参数 → 相同返回；
副作用只落在参数指定的输出路径上。
"""


class Reporter:
    def write_workload_report(self, ctx, workload, log_dir,
                              cluster_snapshot, store_nodes, *, early=False):
        """为一个 workload 出 <cfg>.csv 与 report.html / data.js / meta.json；
        返回 CSV 行（供整次运行的 detail CSV 汇总）。

        early=True：失败/停机的部分报表——已拉回多少数据出多少（early_stop）。
        """
        ...

    def write_run_report(self, ctx, outcomes):
        """为整次运行出 benchmark_detail.csv 与 overview.html；按 --png 画图。"""
        ...

    def cleanup_intermediates(self, ctx, failed):
        """报表验证后清理成功 workload 的中间产物；失败者保留，
        report/ 与 profiling/ 永远保留。"""
        ...

    def rebuild(self, ts, run_specs):
        """--rebuild-report：从一次已有运行的本地产物重建全部报表与 CSV；返回退出码。"""
        ...
