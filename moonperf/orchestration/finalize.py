"""B · 收尾：后台汇合 → run 级报表 → sweep-end → 部署拆除 → 中间产物清理
→ 整集群清理 → keep-debug 等待。"""
from utils import log

from moonperf.execution import deploy_for
from moonperf.orchestration import background, lifecycle


def finalize(ctx, outcomes, failed, last_success):
    # a) 汇合后台后处理；失败者补记账（一行 [FAIL]）
    done = {}
    for name, ok, result, err in background.join():
        if ok:
            done[name] = result
        else:
            failed.append(name)
            log("[FAIL] scenario {}: {}".format(name, err))
    final = [done.get(o.name, o) for o in outcomes]

    # b) run 级报表：detail CSV + overview（+ 按需 PNG——已裁定含在
    #    write_run_report 内，B 不单独提交画图任务）
    ctx["reporter"].write_run_report(ctx, final)

    # c) sweep-end：最后成功者坐标上的三动作（方案甲：其工作单元仍活，
    #    full 清 key 对全 8 格生效）
    if last_success is not None and last_success.sweep_target:
        deploy = deploy_for(ctx["deploy"])
        ran = deploy.remove_keys(ctx, last_success.workload, "full",
                                 target=last_success.sweep_target)
        if ran:
            pass  # 【接缝】条件回拉 final.remove-keys.log（待 C 回拉原语与 ran 语义）
        # 【接缝】run 级 pod/Deployment/ConfigMap 删除（待 C run 级面）

    # d) 拆除部署环境（keep-debug：推迟到 STOP）
    if not ctx.get("k8s_keep_debug"):
        lifecycle.cleanup_on_exit(ctx)

    # e) 报表验证后清理中间产物（失败者保留；report/ 与 profiling/ 永远保留）
    ctx["reporter"].cleanup_intermediates(ctx, failed)

    # f) --clean-up：先杀台账进程（脚本/二进制随后才随目录消失）
    if ctx["flags"].get("clean_up"):
        lifecycle.reap_leftovers(ctx)
        lifecycle.cleanup_cluster(ctx)

    # g) keep-debug：阻塞等待 STOP；收场交给停机路径（cleanup_on_stop）
    if ctx.get("k8s_keep_debug"):
        lifecycle.hold_for_debug(ctx)            # 抛出 StopRequested

    return {"mode": "run", "ts": ctx["ts"], "ts_dir": ctx["ts_dir"],
            "ok": [o.name for o in final if o.name not in failed],
            "failed": failed}
