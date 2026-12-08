"""B · 收尾：等后处理 → 整次运行报表 → sweep-end 清 key → 部署拆除 → 中间产物清理。"""
from moonperf.execution import deploy_for
from moonperf.orchestration import background, lifecycle


def finalize(ctx, outcomes, failed):
    # 1) 等后台后处理；失败者记入 failed
    done = {}
    for name, ok, result, err in background.join():
        if ok:
            done[name] = result
        else:
            failed.append(name)
    final = [done.get(o["name"], o) for o in outcomes]

    reporter = ctx["reporter"]
    # 2) 整次运行报表（detail CSV + overview，按 --png 画图）
    reporter.write_run_report(ctx, [o for o in final
                                    if o["name"] not in failed])

    # 3) sweep-end：对最后一个成功的 workload 做全量清 key
    last = next((o for o in reversed(final) if o["name"] not in failed), None)
    if last is not None and last.get("sweep_target"):
        deploy_for(ctx["deploy"]).remove_keys(
            ctx, last["workload"], "full", target=last["sweep_target"])

    # 4) 拆除部署环境（k8s 命名空间 / ssh 无）
    lifecycle.cleanup_on_exit(ctx)

    # 5) 报表验证通过后清理中间产物（失败者保留）
    reporter.cleanup_intermediates(ctx, failed)

    # 6) --clean-up：整集群清理
    if ctx["flags"].get("clean_up"):
        lifecycle.cleanup_cluster(ctx)

    return {
        "mode": "run",
        "ts": ctx["ts"],
        "ts_dir": ctx["ts_dir"],
        "ok": [o["name"] for o in final if o["name"] not in failed],
        "failed": failed,
    }
