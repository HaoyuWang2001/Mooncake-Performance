"""B · 主链 run(run_specs)：逐 workload 编排（B 唯一的循环，循环体零格子分叉）。

四条路径：
  成功  → destroy → 提交后台报表（冻结视图）→ 刷新 last_success
  失败  → ScenarioFailed → 一行 [FAIL] + 早报表 + reap + keep-debug → 记账
  停止  → StopRequested 穿透循环 → 停机收场（汇合后台 + cleanup_on_stop）→ 冒出
  bug   → 其他异常穿透（不吞、不伪装成失败）
"""
import os

from utils import log, log_phase

from moonperf.collection.interface import Collector
from moonperf.core.snapshot import cluster_snapshot
from moonperf.execution import ScenarioFailed, deploy_for, runner_for
from moonperf.orchestration import (background, finalize, lifecycle,
                                    postprocess, prerun)
from moonperf.report.interface import Reporter


def run(run_specs):
    ctx = prerun.pre_run(run_specs)              # 【占位：开跑前操作待设计】
    _assemble(ctx)
    lifecycle.register_cleanup(ctx)

    outcomes, failed, last_success = [], [], None
    try:
        for workload in run_specs["specs"]:      # 顺序即语义：B 不排序不合并
            lifecycle.check_stop()               # workload 边界 = 最安全停止点
            name = workload["workload"]["name"]
            cfg = (workload.get("workload") or {}).get("cfg") or {}
            log_phase("场景 {} (engine={}, scenario={})".format(
                name, workload.get("engine") or cfg.get("engine") or "",
                workload.get("scenario") or cfg.get("scenario") or ""))
            runner = runner_for(workload)        # 8 格查表：B 不看三元组
            try:
                outcome = runner.run(ctx, workload)
            except ScenarioFailed as exc:        # 失败契约单通道
                _handle_failure(ctx, exc)
                failed.append(name)
                continue                         # 单点失败不中断 sweep
            finally:
                runner.destroy(ctx)              # 成功失败都收：进程级幂等（不删 pod）
            if outcome.has_artifacts:
                background.submit(name, postprocess.post_process,
                                  _frozen_view(ctx), workload, outcome)
            outcomes.append(outcome)
            last_success = outcome               # 仅成功者刷新（失败路径已 continue）

        if ctx["dry_run"]:                       # B 中两处 dry 之一；D/E 全程未被触碰
            log("dry-run complete, no artifacts written")
            lifecycle.unregister_cleanup()
            return {"mode": "dry-run", "ts": ctx["ts"], "ts_dir": None,
                    "ok": [o.name for o in outcomes], "failed": failed}
        result = finalize.finalize(ctx, outcomes, failed, last_success)
    except lifecycle.StopRequested:
        _settle_on_stop(ctx, failed)             # 停机收场（含 cleanup_on_stop）
        raise
    lifecycle.unregister_cleanup()               # 正常收场已毕，撤 atexit 兜底
    return result


def _assemble(ctx):
    """B 的装配点：D/E 实例入 ctx。钩子名单终稿（签名由 C 消费）：
      on_measure_start(window)  测量窗口起   → 诊断会话 stage 开始
      on_window_end(window)     窗口结束      → 诊断会话 stage 边界
      on_workload_end(...)      workload 终   → 诊断会话收尾 + 离群点台账
      rendezvous(what, size)    会合屏障      → etcd 会合实现
    实现随 D 层填充批接线；未接线时 C 侧按缺省跳过。"""
    ctx["collector"] = Collector()
    ctx["reporter"] = Reporter()
    ctx["check_stop"] = lifecycle.check_stop
    ctx["stop_exception"] = lifecycle.StopRequested   # C 的模板按此类型原样放行停机


def _handle_failure(ctx, exc):
    """失败后果全在此（B）；早报表自身失败不得顶替原始异常。"""
    log("[FAIL] scenario {}: {} (stage: {})".format(
        exc.name, exc.cause, exc.stage))
    _report_failure_diagnostics(ctx, exc)
    ctx["cluster_snapshot"] = cluster_snapshot(ctx["cluster"])
    try:
        log_dir = exc.log_dir or os.path.join(ctx["ts_dir"], "logs", exc.name)
        ctx["reporter"].write_workload_report(
            ctx, exc.workload, log_dir,
            ctx["cluster_snapshot"], ctx["store_nodes"], early=True)
    except Exception as report_exc:              # noqa: BLE001
        log("[WARN] early report {}: {}".format(exc.name, report_exc))
    if ctx["deploy"] == "k8s":
        ctx["k8s_keep_debug"] = True             # 失败留 ns 供排障（STOP / 下次运行收）
    else:
        lifecycle.reap_leftovers(ctx)            # 直连：杀 .state 台账残留（C run 级）


def _report_failure_diagnostics(ctx, exc):
    """实例级失败诊断：在 [FAIL] 行之后、清理之前输出（对齐 legacy
    _scenario_failure_report）。best-effort，诊断失败不得顶替原始异常。"""
    try:
        deploy_for(ctx.get("deploy") or "").report_failing(
            ctx, getattr(exc, "plan", None), exc.cause)
    except Exception as diag_exc:                # noqa: BLE001
        log("[WARN] failure diagnostics failed: {}".format(diag_exc))


def _settle_on_stop(ctx, failed):
    """停机收场：汇合已提交的后台任务；随后 C 清理本次启动的残留。

    停止路径必须自带可见终局：stop 文件触发的停止没有信号处理器那一行
    ``[STOP] signal ...``，若此处静默，日志只剩触发点之前的最后一行
    （分隔线还叫「运行收尾」，容易被读成正常结束）。
    """
    log_phase("停止收尾")
    log("[STOP] requested: joining background tasks and cleaning up ...")
    for name, ok, _res, err in background.join():
        if not ok:
            failed.append(name)
            log("[FAIL] scenario {}: {}".format(name, err))
    # 【接缝】在途 workload 的拉日志 + 早报表：随 C 运行层设计落定
    lifecycle.cleanup_on_stop(ctx)
    log("[STOP] cleanup done: background joined, deployment leftovers cleaned"
        " (logs/outputs kept)")
    lifecycle.unregister_cleanup()


def _frozen_view(ctx):
    """后台报表任务的冻结视图：提交时刻快照，不含活 cluster。"""
    return {
        "flags": dict(ctx["flags"]), "ts": ctx["ts"], "ts_dir": ctx["ts_dir"],
        "deploy": ctx["deploy"], "dry_run": ctx["dry_run"],
        "cluster_snapshot": cluster_snapshot(ctx["cluster"]),
        "store_nodes": list(ctx["store_nodes"] or []),
        "matrix": ctx.get("matrix"),
        "collector": ctx["collector"], "reporter": ctx["reporter"],
    }
