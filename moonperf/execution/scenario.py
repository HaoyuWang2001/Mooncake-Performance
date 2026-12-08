"""C 层 · 场景轴（接口定义，空实现）。

场景决定"负载拓扑"：有哪些角色、每个角色多少实例、实例落在哪、端口与 QPS。
不出现引擎或部署概念。
"""


class Scenario:
    def plan(self, workload):
        """返回负载计划：{entries, report_kwargs, sweep_target}。

        entries: 每个实例一项（角色 / 编号 / 节点 / 端口 / 线程等）。
        """
        ...


class Basic(Scenario):
    """单角色直连负载。"""


class Pipeline(Scenario):
    """writer → notify → reader 负载。"""
