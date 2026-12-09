"""D 层 · 收集：接口与真实实现。

约束：全部输入来自参数（不读 env / 时钟 / 模块全局）；相同参数 → 相同返回；
副作用只落在参数指定的节点与路径上。

本层只处理**已在本机**的产物（远端 map 的传输编排归 C 收尾段）。
"""
from moonperf.collection import local


class Collector:
    def collect(self, ctx, workload, plan, log_dir, *, pull_raw, timeout_s):
        """本地侧补算：raw-only 客户端日志 → stats / trace 紧凑产物。

        返回 {"stats": [...], "traces": [...]}（已回拉的产物原样保留）。
        """
        return {
            "stats": local.collect_local_stats(log_dir),
            "traces": local.collect_local_traces(log_dir),
        }

    def reduce(self, log_dir, *, early_stop=False):
        """partial.json.gz → reduced.json（幂等）；返回 reduced 路径列表。"""
        return local.finalize_stage(log_dir, early_stop=early_stop)
