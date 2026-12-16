"""B · 收尾：后台汇合 → run 级报表 → sweep-end → 部署拆除 → 中间产物清理
→ 整集群清理 → keep-debug 等待。"""
from utils import log, log_phase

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

    # a2) 用户可见的终局摘要（legacy 同款文案；失败者已逐条 [FAIL]）
    if failed:
        log("SUMMARY: {} scenarios OK, {} FAILED: {}".format(
            len(final), len(failed), ", ".join(failed)))
    else:
        log("SUMMARY: all {} scenarios OK".format(len(final)))

    # b) run 级报表：detail CSV + overview（+ 按需 PNG——已裁定含在
    #    write_run_report 内，B 不单独提交画图任务）
    ctx["reporter"].write_run_report(ctx, final)

    keep_debug = bool(ctx.get("k8s_keep_debug"))
    clean_up = bool(ctx["flags"].get("clean_up"))
    if not keep_debug or clean_up:
        log_phase("运行收尾")
    # c) sweep-end：最后成功者坐标上的全量清库（方案甲：其工作单元仍活）。
    #    条件回拉由 remove_keys 依 target["pull_to"] 完成（C 侧原语）。
    deploy = deploy_for(ctx["deploy"])
    if last_success is not None and last_success.sweep_target:
        ran = deploy.remove_keys(ctx, last_success.workload, "full",
                                 target=last_success.sweep_target)
        if not ran:
            log("sweep-end remove-keys skipped (store already clean)")

    # c2) run 级工作单元删除：清库完成后统一删（方案甲）；keep-debug 时
    #     保留现场（pod/deployment/configmap）到 STOP，收场交停机路径
    if not keep_debug:
        deploy.cleanup_run_workers(ctx)

    # d) 拆除部署环境（keep-debug：推迟到 STOP）
    if not keep_debug:
        lifecycle.cleanup_on_exit(ctx)

    # e) 报表验证后清理中间产物（失败者保留；report/ 与 profiling/ 永远保留）
    ctx["reporter"].cleanup_intermediates(ctx, failed)
    log("done. results in {}".format(ctx["ts_dir"]))

    # f) --clean-up：先杀台账进程（脚本/二进制随后才随目录消失）
    if clean_up:
        lifecycle.reap_leftovers(ctx)
        lifecycle.cleanup_cluster(ctx)

    # g) keep-debug：异常处理——保留现场、阻塞等待 STOP/Ctrl+C；收场交给
    #    停机路径（_settle_on_stop 打「停止收尾」+ cleanup_on_stop）
    if keep_debug and not clean_up:
        log_phase("异常处理")
        lifecycle.hold_for_debug(ctx)            # 抛出 StopRequested

    return {"mode": "run", "ts": ctx["ts"], "ts_dir": ctx["ts_dir"],
            "ok": [o.name for o in final if o.name not in failed],
            "failed": failed}
