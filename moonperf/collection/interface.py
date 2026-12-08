"""D 层 · 收集：接口定义（空实现）。

约束：全部输入来自参数（不读 env / 时钟 / 模块全局）；相同参数 → 相同返回；
副作用只落在参数指定的节点与路径上。
"""


class Collector:
    def collect(self, ctx, workload, plan, log_dir, *, pull_raw, timeout_s):
        """节点上把原始日志就地统计成紧凑产物（stats / csvstats / trace），
        回拉到 log_dir；返回产物清单。"""
        ...

    def reduce(self, log_dir, *, early_stop=False):
        """把各实例的部分统计合并成集群级最终结果 reduced.json；返回其路径。"""
        ...
