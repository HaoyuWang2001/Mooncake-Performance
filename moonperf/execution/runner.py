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
import time

from utils import log, log_phase, log_phase_end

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
            plan = self.engine.realize(
                self.scenario.plan(self._plan_workload(ctx, workload)))
            self._validate_plan(plan, workload)
            self._record_plan_counts(ctx, workload, plan)
            self._plan = plan
            # 计划落地：远端坐标 + env 会话数据（deploy 分发前必须完整）
            self.scenario.prepare(ctx, plan)
            self.engine.log_plan(ctx, plan)
            # 2) 资源：工作单元与文件
            self._stage = "resources"
            log_phase("资源创建", level=2)
            t_phase = time.time()
            self.deploy.create_workers(ctx, plan)
            # 报表主节点：k8s 禁止读取 ssh 时代的 client_node（忽略并 WARN），
            # 一律取物化后的首个工作单元；ssh 保持显式 client_node 优先。
            cfg = workload["workload"]["cfg"]
            workers = plan.get("workers") or []
            if getattr(self.deploy, "ignores_client_node", False):
                if cfg.get("client_node"):
                    log("[WARN] deploy ignores client_node={} in {}; "
                        "using materialized worker {}".format(
                            cfg["client_node"],
                            (workload.get("workload") or {}).get(
                                "name", ""),
                            workers[0] if workers else None))
                cfg["_primary_node"] = workers[0] if workers else None
            else:
                cfg["_primary_node"] = cfg.get("client_node") or (
                    workers[0] if workers else None)
            # 工作单元绑定后的物理准备（实例载荷 / 启动前缀 / NUMA）
            self._stage = "prepare"
            self.engine.prepare(ctx, plan, self.deploy)
            self.deploy.upload_files(ctx, plan, self.engine.files(plan))
            log_phase_end("资源创建", t_phase)
            # 3) 场景执行：清库/数据准备/起跑/窗口/停止全在场景次序内
            self._stage = "execute"
            result = self.scenario.execute(
                ctx, workload, plan, self.engine, self.deploy)
            # 3b) 远端 map（紧凑产物就地生成）→ 本地副本；D 后台只读本地
            self._stage = "map"
            phase = self.engine.collect_phase() or self.scenario.collect_phase()
            t_phase = time.time()
            if phase:
                log_phase(phase, level=2)
            map_and_pull(ctx, plan, self.deploy,
                         ctx.pop("_log_entries", []))
            if phase:
                log_phase_end(phase, t_phase)
            # 4) 收尾：config-end 清库 → 条件原始日志回拉 → 收尾钩子
            self._stage = "config-end"
            log_phase("清理收尾", level=2)
            t_phase = time.time()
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
            log_phase_end("清理收尾", t_phase)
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
            self._rescue_collect(ctx, plan)           # 已跑完窗口的产物先抢救回本地
            try:
                self.deploy.cleanup_workers(ctx, plan)
            except Exception:                          # noqa: BLE001
                pass
            raise ScenarioFailed(
                workload, self._stage, exc,
                log_dir=os.path.join(ctx["ts_dir"], "logs",
                                     workload["workload"]["name"]),
                plan=plan) from exc

    def _rescue_collect(self, ctx, plan):
        """失败路径的抢救收集：已跑完窗口的 map 产物拉回本地供早报表渲染。

        与成功路径同一 map_and_pull 原语（单条目失败 WARN 降级、不重试）；
        抢救自身失败只 WARN，绝不顶替原始异常。停机路径不调用本函数。
        """
        entries = ctx.pop("_log_entries", [])
        if ctx.get("dry_run") or not entries:
            return
        t0 = time.time()
        try:
            produced = map_and_pull(ctx, plan, self.deploy, entries)
        except Exception as exc:                       # noqa: BLE001
            log("[WARN] [rescue] post-failure collect failed: {}".format(exc))
            produced = []
        remote_log_dir = (plan or {}).get("remote_log_dir") or ""
        if remote_log_dir and (ctx["flags"].get("pull_raw_logs")
                               or ctx["flags"].get("png")):
            try:
                self.deploy.pull_files(
                    ctx, plan,
                    posixpath.join(remote_log_dir, "*.log"),
                    os.path.join(ctx["ts_dir"], "logs",
                                 (plan or {}).get("name") or ""))
            except Exception as exc:                   # noqa: BLE001
                log("[WARN] [rescue] raw log pull failed: {}".format(exc))
        log("[rescue] post-failure collect: {} entries, {} products ({:.1f}s)"
            .format(len(entries), len(produced or []), time.time() - t0))

    @staticmethod
    def _plan_workload(ctx, workload):
        """计划期 workload 视图：把 B 解析的 worker 节点集注入 cluster 副本。

        冻结 RunSpec 不被修改（副本仅在计划期使用），Scenario.plan 接口不变；
        场景轴 `_node_count` 优先读 `_worker_nodes`（k8s 通道 N 的来源）。
        """
        nodes = (ctx or {}).get("worker_nodes")
        if not nodes:
            return workload
        cluster = dict((workload or {}).get("cluster") or {})
        cluster["_worker_nodes"] = list(nodes)
        view = dict(workload or {})
        view["cluster"] = cluster
        return view

    def _validate_plan(self, plan, workload):
        """多角色计划不变式预检（legacy validate_multi_role_plan 同位：
        任何集群资源创建前失败，错误信息带 notify_count/readers 真值）。"""
        plan = plan or {}
        writers = plan.get("writers") or []
        readers = plan.get("readers") or []
        if plan.get("process_mode") == "single":
            return
        if not writers or not readers:
            return
        from moonperf.core import workers as core_workers
        cfg = plan.get("cfg") or (
            (workload.get("workload") or {}).get("cfg") or {})
        base = plan.get("base") or {}
        checked = dict(plan, writers=writers, readers=readers,
                       notify_count=plan.get(
                           "notify_count", base.get("notify_count", 1)))
        label = str(cfg.get("scenario") or cfg.get("engine") or "multi-role")
        core_workers.validate_multi_role_plan(checked, cfg, label)

    @staticmethod
    def _record_plan_counts(ctx, workload, plan):
        """运行期真实值写入 workload cfg（legacy 同款键；CSV/报表消费）。

        ``_writer_count``/``_reader_count`` 让 pipeline CSV 的 client_count
        用真实集群总数（报表重建 plan 时 node_count=1，不能自推）；
        ``_kvtest_nodes`` 让报表参数卡给出节点数与 ×N 口径。
        """
        cfg = (workload.get("workload") or {}).get("cfg")
        if cfg is None:
            return
        plan = plan or {}
        writers = plan.get("writers")
        readers = plan.get("readers")
        if isinstance(writers, list) and isinstance(readers, list):
            cfg["_writer_count"] = len(writers)
            cfg["_reader_count"] = len(readers)
        nodes = (ctx or {}).get("worker_nodes")
        cfg["_kvtest_nodes"] = (len(nodes) if nodes
                                else int(plan.get("node_count") or 1))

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
