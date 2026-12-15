"""C 层 · 跨场景协调原语：etcd 会合屏障 + rank+recall /start 对齐栅栏。

跨场景协调原语：只认前缀与期望数，不出现引擎/场景名。dry-run 或未配置
etcd 时直接跳过（返回空 dict）；超时抛 RuntimeError（带已注册/缺失清单）。
"""
import os
import time

from utils import log

from moonperf.execution import deploy as _deploy

_PARALLEL_READY_TIMEOUT_S = 600


def parallel_start_barrier(ctx):
    """跨子进程 rank+recall /start 对齐栅栏（一次性，legacy 同款）。

    run_rank_recall.py 给两个子进程一个私有目录与不同 role
    （--parallel-ready-dir / --parallel-ready-role）。每个子进程在自身
    就绪（python pipeline: writers 会合完成；kvtest: 健康门通过）后原子
    发布 <role>.ready，再阻塞等对端 marker —— 双方同时进入测量窗口。
    一次性：只对齐每个子进程的第一次 /start（共享 rank+recall 压力点），
    不耦合后续 sweep 条目；dry-run 或未设标志时跳过。
    """
    flags = ctx.get("flags") or {}
    ready_dir = flags.get("parallel_ready_dir")
    role = flags.get("parallel_ready_role")
    if (ctx.get("dry_run") or not ready_dir or not role
            or ctx.get("_parallel_ready_done")):
        return
    if role not in ("rank", "recall"):
        raise RuntimeError("invalid parallel ready role: {}".format(role))
    os.makedirs(ready_dir, exist_ok=True)
    marker = os.path.join(ready_dir, role + ".ready")
    tmp = marker + ".{}.tmp".format(os.getpid())
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("{}\n".format(os.getpid()))
    os.replace(tmp, marker)
    peer = "recall" if role == "rank" else "rank"
    peer_marker = os.path.join(ready_dir, peer + ".ready")
    log("[parallel] {} clients registered; holding /start, waiting for "
        "{}".format(role, peer))
    deadline = time.time() + _PARALLEL_READY_TIMEOUT_S
    while not os.path.isfile(peer_marker):
        ctx["check_stop"]()
        if time.time() >= deadline:
            raise RuntimeError(
                "parallel /start barrier timed out after {}s: {} marker "
                "not found".format(_PARALLEL_READY_TIMEOUT_S, peer))
        time.sleep(0.2)
    ctx["_parallel_ready_done"] = True
    log("[parallel] rank and recall aligned at /start; continuing benchmark")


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
