"""C 层 · 运行结果与失败契约（B 消费的命名类型）。

形状可随运行层重设计调整；B 锁定的是语义：name / log_dir / sweep_target /
report_kwargs 四项，以及「结构化失败」这一类别本身。
"""


class RunOutcome:
    """单个 workload 的运行结果（C 产出，B/D/E 消费）。"""

    __slots__ = ("name", "workload", "log_dir", "sweep_target",
                 "report_kwargs", "has_artifacts", "rows")

    def __init__(self, name, workload, log_dir, sweep_target=None,
                 report_kwargs=None, has_artifacts=True, rows=None):
        self.name = name
        self.workload = workload
        self.log_dir = log_dir
        # sweep-end 全量清库坐标（方案甲：返回时工作单元仍存活）
        self.sweep_target = sweep_target
        self.report_kwargs = report_kwargs or {}
        self.has_artifacts = has_artifacts        # dry-run 无产物
        self.rows = rows                          # post_process 回填（CSV 行）


class ScenarioFailed(RuntimeError):
    """场景执行失败（C 抛出；B 的失败处理器消费）。

    C 在抛出前已完成本 workload 进程级幂等清理；``plan`` 携带失败时的
    物理计划（workers/日志目录），B 的失败处理器据此输出实例级诊断。
    StopRequested 与编程 bug 不得伪装成本类。
    """

    def __init__(self, workload, stage, cause, log_dir=None, plan=None):
        super().__init__("scenario {} failed at {}: {}".format(
            workload["workload"]["name"], stage, cause))
        self.workload = workload
        self.name = workload["workload"]["name"]
        self.stage = stage
        self.cause = cause
        self.log_dir = log_dir
        self.plan = plan          # 失败时的物理计划（B 失败诊断取 workers/日志目录）
