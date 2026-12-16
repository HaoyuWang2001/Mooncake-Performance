"""B · 开跑前操作：RunSpec → 活化的运行上下文（ctx）。

一步不改地承载 benchmark.py main() 的开跑前段：停止设施、集群/全局配置
活化、并行旋钮、会合树残留清理、store 容量探测、启动摘要、master 连接
模式校验、诊断矩阵活化、上次运行残留回收、本次结果目录、本地日志设施、
部署环境的 run 级准备。

ctx 键集（B 下游与 C 的共同契约）：

    ts / ts_dir           本次运行标识与本地结果目录
    deploy / dry_run      部署显式轴、是否 dry-run
    flags                 CLI 快照（A 的 flags 原文）
    cluster / globals     活化副本（不污染 A 的冻结 RunSpec）
    profile / matrix      诊断配置原文 / 活化矩阵
    stop_file             协作停止文件
    cluster_snapshot      冻结视图初始快照（提交时刻刷新，见 B 主链）
    store_nodes           参与 store 的节点名（ssh 模式）
    worker_nodes          本次 run 的部署工作节点集（计划期 N 的唯一来源）

ctx 由 B 的装配点补齐 D/E 实例、check_stop 与钩子；钩子名单终稿见
mainloop._assemble。standalone cleanup 模式（无 workload）在残留回收后即
返回，ts 与部署准备不做（与 legacy 的 early return 对齐）。
"""
import atexit
import os
import shutil
import sys
import time

from utils import (apply_parallel_knobs, close_detail_log, log, log_phase,
                   set_detail_log)

from moonperf.config import ConfigError
from moonperf.core import paths as core_paths
from moonperf.core.snapshot import cluster_snapshot
from moonperf.deployments import session as deploy_session
from moonperf.execution import deploy_for
from moonperf.orchestration import lifecycle


def pre_run(run_specs):
    """RunSpec → 运行上下文（ctx）。"""
    log_phase("run 参数与环境")
    flags = run_specs["flags"]
    lifecycle.setup_stop(flags)                 # 停止文件 + verbose

    ctx = _identity(run_specs)
    deploy = deploy_for(ctx["deploy"])
    deploy.activate(ctx)                        # 控制器/设置/节点丰富 + 工作区
    apply_parallel_knobs(ctx["globals"])        # 并行旋钮（进程级单例）
    deploy.wipe_rendezvous_tree(ctx)            # 上次崩溃遗留的会合树（WARN-only）
    deploy.probe_store_capacity(ctx)            # store 容量探测（WARN-only）
    _log_summary(ctx)
    hook = getattr(deploy, "log_settings", None)
    if hook is not None:
        hook(ctx)
    _validate_master_mode(ctx["globals"])
    lifecycle.check_stop()

    ctx["matrix"] = _load_matrix(flags)
    if not ctx["dry_run"]:
        deploy.cleanup_leftovers(ctx)           # 上次运行残留（ns + .state）
    if not run_specs["specs"]:
        return ctx                              # standalone cleanup：到此为止

    ctx["worker_nodes"] = _resolve_worker_nodes(deploy, ctx)
    ctx["ts"], ctx["ts_dir"] = _derive_identity(flags)
    if not ctx["dry_run"]:
        _prepare_local(ctx)
    try:
        ctx["cluster_session"] = deploy_session.build_cluster_session(
            ctx["cluster"], ctx["globals"],
            core_paths.remote_layout(ctx["globals"], ctx["ts"])[0])
    except RuntimeError as exc:                  # venv/地址配置错误 → A 错误类型
        raise ConfigError(str(exc))
    log_phase("run 初始化")
    deploy.prepare_environment(ctx)
    ctx["store_nodes"] = _store_nodes(ctx)
    ctx["cluster_snapshot"] = cluster_snapshot(ctx["cluster"])
    return ctx


def _identity(run_specs):
    """上下文壳：身份键 + 三通道活化副本（浅拷，保护冻结 RunSpec）。"""
    flags = run_specs["flags"]
    channels = run_specs["channels"]
    cluster = dict(channels.get("cluster") or {})
    cluster["nodes"] = dict(cluster.get("nodes") or {})
    cluster["_deploy"] = run_specs["deploy"]      # 部署显式轴（legacy 同款注入口）
    return {
        "ts": None,
        "ts_dir": None,
        "deploy": run_specs["deploy"],
        "dry_run": bool(flags.get("dry_run")),
        "flags": flags,
        "cluster": cluster,
        "globals": dict(channels.get("global") or {}),
        "profile": channels.get("profile"),
        "matrix": None,
        "stop_file": flags.get("stop_file"),
        "cluster_snapshot": {},
        "store_nodes": [],
    }


def _resolve_worker_nodes(deploy, ctx):
    """本次 run 的部署工作节点集：场景计划期 N 的唯一来源（空集显式报错）。

    k8s 走 Deployment.cluster_targets（legacy _k8s_pipeline_nodes：全部
    Ready 节点）；ssh 取 cluster.json 的非内部节点。legacy 在场景入口调用
    cluster_workers 得同一结果；此处 run 级解析一次，经 ctx 下发。
    """
    from moonperf.core import workers as core_workers
    _is_k8s, names = core_workers.cluster_workers(
        ctx["cluster"], ctx["dry_run"],
        lambda _cluster, _dry: deploy.cluster_targets(ctx))
    return names


def _rel(path):
    if not path:
        return "-"
    return os.path.relpath(path, core_paths.ROOT)


def _log_summary(ctx):
    """启动摘要：模式、dry-run、三通道路径（k8s 部分由 C 活化时打印）。"""
    flags = ctx["flags"]
    log("mode={} dry_run={} cluster={} global={} profile={}".format(
        ctx["deploy"], ctx["dry_run"], _rel(flags.get("cluster")),
        _rel(flags.get("global_cfg")), _rel(flags.get("profile"))))


def _validate_master_mode(globals_cfg):
    """master_type 选择客户端连接 master 的方式；地址集缺失即配置错误。"""
    master_type = globals_cfg.get("master_type", "") or ""
    if not master_type:
        raise ConfigError(
            "global config requires 'master_type' = \"http\" or \"etcd\" "
            "to select the master connection mode (configs/global.json)")
    if master_type not in ("http", "etcd"):
        raise ConfigError(
            "invalid master_type {!r}: must be \"http\" or \"etcd\"".format(
                master_type))
    if master_type == "etcd":
        if not (globals_cfg.get("etcd_endpoints", "") or ""):
            raise ConfigError(
                "master_type=etcd requires non-empty 'etcd_endpoints' "
                "(e.g. \"etcd://ip:2379;ip:2379\") in configs/global.json")
    else:
        if not (globals_cfg.get("master_addr", "") or ""):
            raise ConfigError(
                "master_type=http requires non-empty 'master_addr' "
                "in configs/global.json")


def _prof_core():
    """诊断矩阵核心（profiling/prof_core.py 非包；与 benchmark.py 同款引入，
    同进程内复用同一模块对象；退役时统一收编）。"""
    base = os.path.join(core_paths.ROOT, "profiling")
    if base not in sys.path:
        sys.path.insert(0, base)
    try:
        import prof_core
    except ImportError:
        return None
    return prof_core


def _apply_monitor_overrides(matrix, flags):
    """--monitor-mem/--monitor-urma on|off 覆盖 profile 矩阵。"""
    overrides = {"mem": flags.get("monitor_mem"),
                 "urma": flags.get("monitor_urma")}
    if matrix is None:
        if any(v == "on" for v in overrides.values()):
            log("[profile] monitor override requested but the profile "
                "matrix has no available tools; staying off")
        return None
    for tool, val in sorted(overrides.items()):
        if val not in ("on", "off"):
            continue
        cfg = matrix["tools"].setdefault(tool, {})
        cfg["enabled"] = (val == "on")
        log("[profile] {} monitor: {}".format(
            "memory" if tool == "mem" else "URMA port",
            "on" if cfg["enabled"] else "off"))
    if not any(c.get("enabled") for c in matrix["tools"].values()):
        log("[profile] all monitors off; not starting the monitor DaemonSet")
        return None
    return matrix


def _load_matrix(flags):
    """诊断矩阵活化：profile 原文 → matrix（含 monitor 覆盖）。"""
    if not flags.get("profile"):
        return None
    prof = _prof_core()
    if prof is None:
        return None
    matrix = prof.load_matrix(flags["profile"])
    matrix = _apply_monitor_overrides(matrix, flags)
    if matrix:
        log("profiling active: {} (trigger={})".format(
            _rel(flags["profile"]), matrix.get("trigger")))
    return matrix


def _derive_identity(flags):
    """(ts, ts_dir)：--result-dir 校验/扁平化，或时间戳目录唯一化。"""
    result_dir = flags.get("result_dir")
    if result_dir:
        ts_dir = os.path.abspath(
            result_dir if os.path.isabs(result_dir)
            else os.path.join(core_paths.ROOT, result_dir))
        try:
            inside = (os.path.commonpath([core_paths.RESULTS_DIR, ts_dir])
                      == core_paths.RESULTS_DIR)
        except ValueError:
            inside = False
        if not inside:
            raise ConfigError(
                "--result-dir must be under {}".format(core_paths.RESULTS_DIR))
        if os.path.exists(ts_dir):
            raise ConfigError(
                "--result-dir already exists: {}".format(ts_dir))
        # 会合/运行标识必须唯一：嵌套结果目录扁平化为 ts
        ts = os.path.relpath(ts_dir, core_paths.RESULTS_DIR).replace(
            os.sep, "-")
        return ts, ts_dir
    ts = time.strftime("%Y%m%d-%H%M")
    ts_dir = os.path.join(core_paths.RESULTS_DIR, ts)
    n = 1
    while os.path.exists(ts_dir):
        ts = "{}-{}".format(time.strftime("%Y%m%d-%H%M"), n)
        ts_dir = os.path.join(core_paths.RESULTS_DIR, ts)
        n += 1
    return ts, ts_dir


def _prepare_local(ctx):
    """本地结果目录：logs/、审计快照、明细日志（benchmark.log）。"""
    ts_dir = ctx["ts_dir"]
    os.makedirs(os.path.join(ts_dir, "logs"), exist_ok=True)
    if not ctx["flags"].get("result_dir"):
        _copy_audit_snapshot(ts_dir)
    set_detail_log(os.path.join(ts_dir, "benchmark.log"))
    atexit.register(close_detail_log)
    log("Results: {}".format(ts_dir))
    log("benchmark log: {}".format(
        os.path.join(ts_dir, "benchmark.log")))


def _copy_audit_snapshot(result_dir):
    """把实例配置快照复制到本次 run 的产物目录 snapshot/（审计/复现）。"""
    src = os.environ.get("MC_INSTANCE_SNAPSHOT")
    if not src or not os.path.isdir(src):
        return
    dest = os.path.join(result_dir, "snapshot")
    if os.path.isdir(dest):
        return
    try:
        shutil.copytree(src, dest)
        log("[snapshot] 配置快照已归档到 {}".format(
            os.path.relpath(dest, core_paths.ROOT)))
    except Exception as exc:                       # noqa: BLE001
        log("[WARN] 配置快照归档失败: {}".format(exc))


def _store_nodes(ctx):
    """参与 store 的节点名：直连模式取 global.json；k8s 拓扑仅展示。"""
    if ctx["deploy"] == "k8s":
        return []
    return list((ctx["globals"].get("mooncake_store_nodes") or []))
