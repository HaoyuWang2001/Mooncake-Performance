"""C 层 · 场景轴（接口定义，空实现）。

场景决定"逻辑负载与流程次序"：有哪些角色、多少实例、落在哪些节点、
扫描表（每个测量窗口测什么），以及窗口之间的次序（会合、栅栏、收尾）。
不出现引擎实现或部署通道的概念——执行细节一律经 engine / deploy 原语完成。
"""


class Scenario:
    def plan(self, workload):
        """返回逻辑负载计划（纯数据，不触达节点）。

        形状（dict）：
          roles          角色表（如 writers / readers），每角色若干逻辑实例
          entries        逻辑实例清单：角色 / 编号 / 节点 / 端口 / 线程等
          windows        扫描表：本次 workload 的测量窗口序列（size × 参数）
          name           本 workload 名（部署物化用）
          workers        节点名列表（回拉 / 清库的目标工作单元）
          remote_dir     远端脚本目录（文件分发用）
          remote_log_dir 远端日志目录（pod 日志子目录 / mkdir 用）
          worker_specs   工作单元物化声明：
                         [{"kind": "pod", "role": ...} |
                          {"kind": "deployment", "role": ..., "replicas": N}]
          scenario_params / cluster_session  实例配置派生输入（分发用）
          report_kwargs  报表参数（nodes / qps_target / launch_mode …）
          sweep_target   收尾全量清库坐标（返回时工作单元仍存活）
        """
        ...

    def execute(self, ctx, workload, plan, engine, deploy):
        """本场景的流程脚本：清库时机、数据准备时机、起跑次序与会合、
        窗口推进、停哪些角色、每窗口收尾。

        边界：
          - 进程实现与控制协议一律经 engine（realize 之后的物理计划）。
          - 一切节点侧动作一律经 deploy。
          - 窗口结束调用 ctx["on_window_end"]（若 B 已接线）；测量窗口起
            调用 ctx["on_measure_start"]（若已接线）。
        返回执行结果（dict）：sweep_target / report_kwargs / 窗口清单。
        """
        ...


class Basic(Scenario):
    """单角色直连负载（combo × size 扫描）。"""


class Pipeline(Scenario):
    """writer → notify → reader 负载（按 size 交错、会合与栅栏）。"""
