"""C 层 · Runner 抽象父类：一个 workload 的**唯一**生命周期模板。

三条轴由绑定类声明（见 cells.py）：scenario / engine / deploy。
轴对象必须无状态——8 个绑定类共享同一批实例。

【模板内部顺序待订正】当前顺序沿用今日 runner（basic 的 pre-run remove-keys
仅 basic 适用，取消该步骤的时机随模板订正一并处理）。
"""
import os
import time

from moonperf.execution.outcome import RunOutcome


class Runner:
    scenario = None
    engine = None
    deploy = None

    def __init__(self):
        self._plan = None

    def run(self, ctx, workload):
        plan = self.engine.adapt(self.scenario.plan(workload))
        self._plan = plan
        self.deploy.create_workers(ctx, plan)
        self.deploy.upload_files(ctx, plan, self.engine.files(plan))
        self.deploy.remove_keys(ctx, workload, "pre-run")   # basic 才有——待订正
        for entry in plan["entries"]:
            self.deploy.start(ctx, workload, self.engine.command(entry))
        self._wait(ctx, workload, plan)
        self.deploy.collect_profiling(ctx, workload)
        return self._outcome(ctx, workload, plan)

    def destroy(self, ctx):
        """释放本 workload 的全部资源；幂等、不抛。"""
        self.deploy.cleanup_workers(ctx, self._plan)
        self._plan = None

    def _wait(self, ctx, workload, plan):
        """【待订正】等 measured 窗口结束；每轮检查停止。"""
        cfg = workload["workload"]["cfg"]
        warmup = float((cfg.get("warmup") or {}).get("duration") or 0)
        duration = float(cfg.get("duration") or 0)
        deadline = time.monotonic() + warmup + duration
        while time.monotonic() < deadline:
            ctx["check_stop"]()
            time.sleep(1.0)

    def _outcome(self, ctx, workload, plan):
        name = workload["workload"]["name"]
        return RunOutcome(
            name=name,
            workload=workload,
            log_dir=os.path.join(ctx["ts_dir"], "logs", name),
            sweep_target=(plan or {}).get("sweep_target"),
            report_kwargs=(plan or {}).get("report_kwargs") or {},
            has_artifacts=not ctx["dry_run"],
        )
