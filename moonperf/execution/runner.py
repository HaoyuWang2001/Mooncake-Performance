"""C 层 · Runner 抽象父类：一个 workload 的**唯一**生命周期模板。

三条轴由绑定类声明（见 cells.py）：scenario / engine / deploy。
轴对象必须无状态——8 个绑定类共享同一批实例。

四段：计划（场景给逻辑拓扑 → 引擎给物理实现）→ 资源（工作单元/文件）→
场景执行（清库/数据准备/起跑/窗口/停止的次序全在场景轴内）→ 收尾
（config-end 清库 → 条件原始日志回拉 → workload 收尾钩子）。

失败契约：任何非停机异常 → 进程级幂等清理后包装为 ``ScenarioFailed``
（stage 与物理计划随行；B 记一行 [FAIL] 后按实例输出失败诊断）；
停止异常（ctx["stop_exception"]）原样穿透。
"""
import os
import posixpath

from utils import log_phase

from moonperf.execution.map import map_and_pull
from moonperf.execution.outcome import RunOutcome, ScenarioFailed


class Runner:
    scenario = None
    engine = None
    deploy = None

    def __init__(self):
        self._plan = None
        self._stage = "init"

    def run(self, ctx, workload):
        plan = None
        try:
            # 1) 计划：场景给逻辑拓扑，引擎给物理实现
            self._stage = "plan"
            plan = self.engine.realize(self.scenario.plan(workload))
            self._plan = plan
            # 计划落地：远端坐标 + env 会话数据（deploy 分发前必须完整）
            self.scenario.prepare(ctx, plan)
            self.engine.log_plan(ctx, plan)
            # 2) 资源：工作单元与文件
            self._stage = "resources"
            log_phase("资源创建", level=2)
            self.deploy.create_workers(ctx, plan)
            # 报表主节点：配置显式 client_node 优先（直连），否则取物化后的
            # 首个工作单元（k8s 即 client pod；legacy _primary_node 同款）
            cfg = workload["workload"]["cfg"]
            workers = plan.get("workers") or []
            cfg["_primary_node"] = cfg.get("client_node") or (
                workers[0] if workers else None)
            # 工作单元绑定后的物理准备（实例载荷 / 启动前缀 / NUMA）
            self._stage = "prepare"
            self.engine.prepare(ctx, plan, self.deploy)
            self.deploy.upload_files(ctx, plan, self.engine.files(plan))
            # 3) 场景执行：清库/数据准备/起跑/窗口/停止全在场景次序内
            self._stage = "execute"
            result = self.scenario.execute(
                ctx, workload, plan, self.engine, self.deploy)
            # 3b) 远端 map（紧凑产物就地生成）→ 本地副本；D 后台只读本地
            self._stage = "map"
            phase = self.engine.collect_phase() or self.scenario.collect_phase()
            if phase:
                log_phase(phase, level=2)
            map_and_pull(ctx, plan, self.deploy,
                         ctx.pop("_log_entries", []))
            # 4) 收尾：config-end 清库 → 条件原始日志回拉 → 收尾钩子
            self._stage = "config-end"
            log_phase("清理收尾", level=2)
            self.deploy.remove_keys(
                ctx, workload, "config-end",
                target=self._remove_target(plan, when="config end"))
            if (ctx["flags"].get("pull_raw_logs")
                    or ctx["flags"].get("png")):
                self._stage = "pull-raw"
                self.deploy.pull_files(
                    ctx, plan,
                    posixpath.join(
                        (plan or {}).get("remote_log_dir") or "", "*.log"),
                    os.path.join(ctx["ts_dir"], "logs",
                                 workload["workload"]["name"]))
            hook = ctx.get("on_workload_end")
            if hook is not None:
                hook(ctx, workload, plan, result)
            return self._outcome(ctx, workload, plan, result)
        except ScenarioFailed:
            raise
        except Exception as exc:                      # noqa: BLE001
            stop_exc = ctx.get("stop_exception")
            if stop_exc is not None and isinstance(exc, stop_exc):
                raise                                 # 停机：收资源归 destroy / B 收场
            try:
                self.deploy.cleanup_workers(ctx, plan)
            except Exception:                          # noqa: BLE001
                pass
            raise ScenarioFailed(
                workload, self._stage, exc,
                log_dir=os.path.join(ctx["ts_dir"], "logs",
                                     workload["workload"]["name"]),
                plan=plan) from exc

    def destroy(self, ctx):
        """释放本 workload 的进程级资源；幂等、不抛。"""
        try:
            self.deploy.cleanup_workers(ctx, self._plan)
        except Exception:                              # noqa: BLE001
            pass
        self._plan = None

    @staticmethod
    def _remove_target(plan, when=None):
        """清库坐标的通用派生（计划契约键；场景负责生产）。"""
        workers = (plan or {}).get("workers") or []
        return {"worker": workers[0] if workers else None,
                "runner": (plan or {}).get("runner"),
                "log_dir": (plan or {}).get("remote_log_dir"),
                "log_name": (plan or {}).get("name"),
                "when": when}

    def _outcome(self, ctx, workload, plan, result):
        name = workload["workload"]["name"]
        result = result or {}
        return RunOutcome(
            name=name,
            workload=workload,
            log_dir=os.path.join(ctx["ts_dir"], "logs", name),
            sweep_target=(result.get("sweep_target")
                          or (plan or {}).get("sweep_target")),
            report_kwargs=(result.get("report_kwargs")
                           or (plan or {}).get("report_kwargs") or {}),
            has_artifacts=not ctx["dry_run"],
        )
