"""C 层 · etcd 会合屏障（orchestrator 侧）：等待注册数达到期望。

跨场景协调原语：只认前缀与期望数，不出现引擎/场景名。dry-run 或未配置
etcd 时直接跳过（返回空 dict）；超时抛 RuntimeError（带已注册/缺失清单）。
"""
import time

from moonperf.execution import deploy as _deploy


def barrier(ctx, prefix, expected, *, what="clients", timeout_s=None):
    """轮询 etcd 前缀直到 `expected` 个注册；返回 {key: value}。"""
    globals_cfg = ctx.get("globals") or {}
    endpoints = (globals_cfg.get("etcd_endpoints") or "").strip()
    if ctx.get("dry_run") or not endpoints or expected <= 0:
        return {}
    if timeout_s is None:
        try:
            timeout_s = float(globals_cfg.get("rendezvous_timeout_s") or 120)
        except (TypeError, ValueError):
            timeout_s = 120.0
    run_id = ctx.get("ts") or ""
    key_prefix = "mcbench/{}/{}/".format(run_id, prefix)
    started = time.time()
    while True:
        kvs = _deploy._etcd_range(ctx["cluster"], endpoints, key_prefix)
        if len(kvs) >= expected:
            return kvs
        if time.time() - started > timeout_s:
            raise RuntimeError(
                "rendezvous: only {}/{} {} registered in etcd after {}s "
                "(run_id={}, registered keys={})".format(
                    len(kvs), expected, what, int(timeout_s), run_id,
                    sorted(kvs)))
        ctx["check_stop"]()
        time.sleep(1.0)
