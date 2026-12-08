"""B · 主链 run(run_specs)。

跑：开跑前操作 → 逐 workload（建 runner → run → destroy）→ 收尾。
停：任意检查点抛 StopRequested；B 先完成停机收场再向上冒出。
dry-run：C 读 ctx["dry_run"] 只打印不执行；D/E 不被调用（无产物）；
         B 里只在收尾前出现一次。
【逐 workload 的内部流程与后处理流程待订正。】
"""
from moonperf.collection.interface import Collector
from moonperf.execution import runner_for
from moonperf.orchestration import background, finalize, lifecycle
from moonperf.orchestration import postprocess, prerun
from moonperf.report.interface import Reporter


def run(run_specs):
    ctx = prerun.pre_run(run_specs)
    ctx["collector"] = Collector()
    ctx["reporter"] = Reporter()
    ctx["check_stop"] = lifecycle.check_stop
    lifecycle.register_cleanup(ctx)

    outcomes, failed = [], []
    try:
        for workload in run_specs["specs"]:
            lifecycle.check_stop()
            runner = runner_for(workload)
            try:
                outcome = runner.run(ctx, workload)
            except Exception:  # noqa: BLE001  单个 workload 失败不中断 sweep
                failed.append(workload["workload"]["name"])
                continue
            finally:
                runner.destroy(ctx)
            if outcome["has_artifacts"]:
                background.submit(outcome["name"],
                                  postprocess.post_process,
                                  ctx, workload, outcome)
            outcomes.append(outcome)
    except lifecycle.StopRequested:
        lifecycle.cleanup_on_stop(ctx)
        raise

    if ctx["dry_run"]:
        return {"mode": "dry-run", "ts": ctx["ts"], "ts_dir": None,
                "ok": [o["name"] for o in outcomes], "failed": failed}

    result = finalize.finalize(ctx, outcomes, failed)
    lifecycle.unregister_cleanup()
    return result
