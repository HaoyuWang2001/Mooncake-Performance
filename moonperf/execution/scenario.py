"""C 层 · 场景轴：逻辑计划与流程次序。

场景产出逻辑计划（不出现引擎实现或部署通道概念），执行时用 engine /
deploy 原语拼装本场景的流程：清库时机、数据准备时机、起跑次序与会合、
窗口推进、停哪些角色、每窗口钩子。

ctx 钩子（B 装配时接线；未接线则跳过）：
  on_measure_start(window)  测量窗口起
  on_window_end(window)     窗口结束（D.collect / per_stage 诊断边界）
  rendezvous(what, size)    会合屏障（prerun 装配）
"""
import os
import posixpath
import time

from utils import log, log_phase, log_phase_end

from moonperf.core import paths as core_paths
from moonperf.scenarios import base as _scenario_base
from moonperf.scenarios.basic import scenario as _basic
from moonperf.scenarios.pipeline import scenario as _pipeline


class Scenario:
    def plan(self, workload):
        """返回逻辑负载计划（纯数据，不触达节点）。"""
        ...

    def prepare(self, ctx, plan):
        """resources 段前置：落地远端坐标与 env 会话数据（不改拓扑）。"""
        ...

    def execute(self, ctx, workload, plan, engine, deploy):
        """本场景的流程脚本；返回执行结果（sweep_target / report_kwargs）。"""
        ...

    def collect_phase(self):
        """收集阶段分隔线名（场景专属；默认无）。"""
        return None


def _hook(ctx, name, payload):
    fn = ctx.get(name)
    if fn is not None:
        fn(payload)


def _node_count(workload):
    cluster = (workload or {}).get("cluster") or {}
    resolved = cluster.get("_worker_nodes")
    if resolved:                       # B 解析的部署工作节点集（k8s 通道唯一来源）
        return len(resolved)
    nodes = [n for n in (cluster.get("nodes") or {})
             if not str(n).startswith("_")]
    return len(nodes) or 1


def _cluster_nodes(ctx):
    cluster = ctx.get("cluster") or {}
    return sorted(n for n in (cluster.get("nodes") or {})
                  if not str(n).startswith("_"))


def _coords(ctx, plan, runner_script):
    globals_cfg = ctx.get("globals") or {}
    _remote_dir, remote_scripts, remote_log_dir = core_paths.remote_layout(
        globals_cfg, ctx["ts"])
    return {
        "workers": _cluster_nodes(ctx),
        "remote_dir": remote_scripts,
        "remote_log_dir": remote_log_dir,
        "runner": posixpath.join(remote_scripts, runner_script),
    }


def _resolve_basic_workers(ctx, plan):
    """basic 单主机语义：ssh 模式按 client_node 钉定工作节点；k8s 忽略。

    controller 通道的工作单元由部署层物化（单 client pod），此处不介入。
    """
    cluster = (ctx or {}).get("cluster") or {}
    if cluster.get("_controller") is not None:
        return
    cfg = plan.get("cfg") or {}
    node = str(cfg.get("client_node") or "").strip()
    nodes = plan.get("workers") or []
    if not node:
        raise _scenario_base.ScenarioError(
            "basic requires client_node in ssh mode (cluster node name)")
    if node not in nodes:
        raise _scenario_base.ScenarioError(
            "basic client_node {!r} is not a cluster node (nodes: {})".format(
                node, ", ".join(sorted(nodes)) or "<none>"))
    plan["workers"] = [node]


def _prepare_plan(ctx, plan, runner_script, extra_params=None):
    """resources 段前置：远端坐标 + env 会话数据。

    deploy 的 create_workers/upload_files 在 execute 之前就要读写这些键
    （脚本分发、ConfigMap、清库坐标），因此不能等到 execute 段再补。
    """
    plan.update(_coords(ctx, plan, runner_script))
    cfg = plan.get("cfg") or {}
    plan["cluster_session"] = ctx["cluster_session"]
    params = _scenario_base.scenario_params(
        cfg, cfg.get("work_mode", cfg.get("mode", "")))
    if extra_params:
        params.update(extra_params)
    plan["scenario_params"] = params


def _rendezvous_timeout_s(ctx):
    try:
        return int((ctx.get("globals") or {}).get(
            "rendezvous_timeout_s", 120) or 120)
    except (TypeError, ValueError):
        return 120


def _pipeline_params(ctx, plan):
    """多角色负载的 env 键（legacy pipeline 参数块同逻辑）。"""
    cfg = plan.get("cfg") or {}
    p = plan.get("base") or plan
    timeout = _rendezvous_timeout_s(ctx)
    if (ctx.get("flags") or {}).get("parallel_ready_dir"):
        timeout += 600                       # 跨子进程就绪门上限
    return {
        "BENCH_WRITER_COUNT": str(len(plan.get("writers") or [])),
        "BENCH_READER_COUNT": str(len(plan.get("readers") or [])),
        "BENCH_TARGET_QPS": str(p.get("per_writer_qps")),
        "BENCH_NOTIFY_COUNT": str(p.get("notify_count")),
        "BENCH_NOTIFY_THREADS": str(p.get("notify_threads")),
        "BENCH_NOTIFY_ASYNC": "true" if p.get("notify_async") else "false",
        "BENCH_NOTIFY_MAX_INFLIGHT": str(p.get("notify_max_inflight")),
        "BENCH_NOTIFY_QUEUE_SIZE": str(p.get("notify_queue_size")),
        "BENCH_NOTIFY_PIPELINE": ",".join(cfg.get("notify_pipeline", [])),
        "BENCH_TRAFFIC_MODE": cfg.get("traffic_mode", "pulse"),
        "BENCH_DURATION": str(cfg.get("duration", 30)),
        "BENCH_BATCH_SIZE": str(cfg.get("batch_size", 1)),
        # pipeline 下 basic-only 变量清空
        "BENCH_OPERATION": "",
        "BENCH_WARMUP_DURATION": str(
            (cfg.get("warmup") or {}).get("duration", 0)),
        # etcd 会合作用域（客户端 /start 等待窗口）
        "BENCH_RUN_ID": ctx.get("ts") or "",
        "BENCH_RENDEZVOUS_TIMEOUT": str(timeout),
    }


def _remove_target(plan, when=None, ds=None):
    name = plan.get("name") or ""
    log_name = "{}.{}".format(name, ds) if ds else name
    return {
        "worker": (plan.get("workers") or [None])[0],
        "runner": plan.get("runner"),
        "log_dir": plan.get("remote_log_dir"),
        "log_name": log_name,
        "when": when,
        "pull_to": plan.get("local_log_dir"),
    }


def _sweep_target(ctx, plan):
    target = _remove_target(plan, when="sweep end")
    target["pull_to"] = os.path.join(ctx.get("ts_dir") or "", "logs")
    return target


def _result(plan):
    return {
        "sweep_target": plan.get("sweep_target") or _remove_target(plan),
        "report_kwargs": plan.get("report_kwargs") or {},
    }


class Basic(Scenario):
    """单角色直连负载：批处理窗口逐条，或单角色受管实例单窗口。"""

    def plan(self, workload):
        cfg = (workload.get("workload") or {}).get("cfg") or {}
        name = (workload.get("workload") or {}).get("name") or ""
        base = _basic.plan(cfg, _node_count(workload))
        return {
            "name": name,
            "cfg": cfg,
            "sizes": base["sizes"],
            "runs": base["runs"],
            "role": base["role"],
            "base": base["base"],
            "node_count": base["node_count"],
            "needs_prefill": base.get("role") == "reader",
        }

    def prepare(self, ctx, plan):
        _prepare_plan(ctx, plan, "run_benchmark_basic.sh")
        _resolve_basic_workers(ctx, plan)

    def execute(self, ctx, workload, plan, engine, deploy):
        plan["sweep_target"] = _sweep_target(ctx, plan)
        log_phase("清库 remove-keys", level=2)
        t_phase = time.time()
        deploy.remove_keys(ctx, workload, "pre-run", _remove_target(plan))
        log_phase_end("清库 remove-keys", t_phase)
        managed = [p for p in plan.get("processes") or []
                   if p.get("kind") == "managed"]
        if managed or plan.get("instances"):
            engine.gen_data(ctx, plan, deploy)
            _execute_managed_windows(ctx, plan, engine, deploy)
        else:
            log_phase("基准测试", level=2)
            t_phase = time.time()
            engine.gen_data(ctx, plan, deploy)
            _execute_batch_windows(ctx, plan, engine, deploy)
            log_phase_end("基准测试", t_phase)
        return _result(plan)


class Pipeline(Scenario):
    """多角色负载：按 size 交错，会合与栅栏，writers 先退出。"""

    def collect_phase(self):
        return "收集"

    def plan(self, workload):
        cfg = (workload.get("workload") or {}).get("cfg") or {}
        name = (workload.get("workload") or {}).get("name") or ""
        node_count = _node_count(workload)
        base = _pipeline.plan(cfg, node_count)
        sizes = [str(s) for s in (cfg.get("data_size") or [])]
        return {
            "name": name,
            "cfg": cfg,
            "sizes": sizes,
            "base": base,
            "writers": base["writers"],
            "readers": base["readers"],
            "reader_threads": base.get("reader_threads", 1),
            "node_count": node_count,
            "needs_prefill": False,
        }

    def prepare(self, ctx, plan):
        _prepare_plan(ctx, plan, "run_benchmark_pipeline.sh",
                      extra_params=_pipeline_params(ctx, plan))

    def execute(self, ctx, workload, plan, engine, deploy):
        plan["sweep_target"] = _sweep_target(ctx, plan)
        sizes = plan.get("sizes") or []
        processes = plan.get("processes") or []
        for ds in sizes:
            log_phase("清库 remove-keys", level=2)
            t_phase = time.time()
            deploy.remove_keys(ctx, workload, "pre-run",
                               _remove_target(plan, when="{} start".format(ds),
                                              ds=ds))
            log_phase_end("清库 remove-keys", t_phase)
            engine.gen_data(ctx, dict(plan, sizes=[ds]), deploy)
            window = []
            cfg = plan.get("cfg") or {}
            for p in processes:
                role = p.get("role")
                item = dict(p, size=ds,
                            node=p.get("node") or _slot_node(plan, p),
                            log=_instance_log(plan, p, ds))
                item.setdefault("client_id",
                                p.get("gid", p.get("index", 0)))
                item.setdefault(
                    "op",
                    ((cfg.get("writer") or {}).get("operation") or "put")
                    if role == "writer"
                    else ((cfg.get("reader") or {}).get("operation")
                          or "get"))
                window.append(item)
            for item in window:
                if not item.get("cfg_file"):
                    item["cfg_file"] = "{}/cfg/{}.i{}.json".format(
                        plan.get("remote_dir") or "",
                        plan.get("name") or "",
                        item.get("iid", item.get("gid", item.get("index", 0))))
            plan_for_window = dict(plan, processes=window, pids=[])
            log_phase("启动实例", level=2)
            t_phase = time.time()
            engine.launch(ctx, plan_for_window, deploy, role="reader")
            if getattr(engine, "needs_rendezvous", True):
                _rendezvous(ctx, plan_for_window, "readers", ds)
            engine.launch(ctx, plan_for_window, deploy, role="writer")
            if getattr(engine, "needs_rendezvous", True):
                _rendezvous(ctx, plan_for_window, "writers", ds)
            engine.start(ctx, plan_for_window, deploy)
            log_phase_end("启动实例", t_phase)
            log_phase("测量", level=2)
            t_phase = time.time()
            _hook(ctx, "on_measure_start", {"size": ds})
            engine.wait(ctx, plan_for_window, deploy)
            engine.stop(ctx, plan_for_window, deploy)
            _hook(ctx, "on_window_end", {"size": ds})
            log_phase_end("测量", t_phase)
            plan.setdefault("pids", []).extend(
                plan_for_window.get("pids") or [])
        return _result(plan)


# ---- 执行辅助 --------------------------------------------------------------

def _execute_batch_windows(ctx, plan, engine, deploy):
    prefilled = None
    prefill = getattr(engine, "prefill", None)
    for proc in plan.get("processes") or []:
        size = proc.get("size")
        if plan.get("needs_prefill") and prefill is not None \
                and size != prefilled:
            # get 族每个 data_size 窗口前按该 size 重新预填充（value.bin 只按
            # scenario 存一份，跨 size 不能复用）
            prefill(ctx, plan, deploy, size)
            prefilled = size
        window = {"size": size,
                  "combo": (proc.get("clients"), proc.get("threads"))}
        _hook(ctx, "on_measure_start", window)
        engine.launch(ctx, dict(plan, processes=[proc]), deploy)
        _hook(ctx, "on_window_end", window)


def _execute_managed_windows(ctx, plan, engine, deploy):
    entries = plan.get("instances") or []
    windows = plan.get("windows")
    if windows:
        by_iid = {}
        for e in entries:
            if e.get("iid") is not None:
                by_iid[int(e["iid"])] = e
        groups = []
        for win in windows:
            iids = win.get("iids")
            if iids is None:
                sel = [e for e in entries
                       if e.get("run_index") == win.get("run_index")]
            else:
                sel = [by_iid[int(i)] for i in iids if int(i) in by_iid]
            groups.append((win.get("size"), sel))
    else:
        sizes = plan.get("sizes") or [None]
        groups = [(ds, entries) for ds in sizes]
    for ds, group in groups:
        window = []
        for entry in group:
            item = dict(entry, size=ds,
                        node=entry.get("node") or _slot_node(plan, entry),
                        log=_instance_log(plan, entry, ds))
            if not item.get("cfg_file"):
                item["cfg_file"] = "{}/cfg/{}.i{}.json".format(
                    plan.get("remote_dir") or "",
                    plan.get("name") or "", item.get("iid", 0))
            window.append(item)
        plan_for_window = dict(plan, instances=window, pids=[])
        plan_for_window.pop("processes", None)
        log_phase("启动实例", level=2)
        t_phase = time.time()
        engine.launch(ctx, plan_for_window, deploy)
        engine.start(ctx, plan_for_window, deploy)
        log_phase_end("启动实例", t_phase)
        log_phase("测量", level=2)
        t_phase = time.time()
        _hook(ctx, "on_measure_start", {"size": ds})
        engine.wait(ctx, plan_for_window, deploy)
        engine.stop(ctx, plan_for_window, deploy)
        _hook(ctx, "on_window_end", {"size": ds})
        log_phase_end("测量", t_phase)
        plan.setdefault("pids", []).extend(plan_for_window.get("pids") or [])


def _slot_node(plan, entry):
    workers = plan.get("workers") or [""]
    slot = int(entry.get("slot", 0) or 0)
    return workers[slot % len(workers)]


def _instance_log(plan, proc, ds):
    c = proc.get("num_clients")
    t = proc.get("num_threads")
    if c is None or t is None:
        c = 1
        t = int(plan.get("reader_threads") or 1)
    base = "{}/{}.benchmark_c{}_t{}_{}".format(
        plan.get("remote_log_dir") or "", plan.get("name") or "",
        int(c), int(t), ds)
    role = proc.get("role")
    if role == "reader":
        return "{}.reader_{}_r{}_p{}.log".format(
            base, proc.get("node"), proc.get("index"), proc.get("port"))
    if role == "client":
        return "{}.client_{}_i{}_p{}.log".format(
            base, proc.get("node"), proc.get("iid", proc.get("index")),
            proc.get("port"))
    return "{}.writer_{}_w{}.log".format(
        base, proc.get("node"), proc.get("gid") or proc.get("iid"))


def _rendezvous(ctx, plan, what, ds):
    """会合屏障：优先 ctx 钩子；否则 C 的 etcd 原语（dry-run/未配置跳过）。"""
    fn = ctx.get("rendezvous")
    if fn is not None:
        fn(what, ds)
        return
    from moonperf.execution import rendezvous
    role = "readers" if what == "readers" else "writers"
    n = len(plan.get(role) or [])
    log("[pipeline] launched {} {}, waiting rendezvous".format(n, what))
    t0 = time.time()
    rendezvous.barrier(ctx, what, n, what=what)
    if not ctx.get("dry_run"):
        log("[pipeline] rendezvous: {}/{} {} registered ({:.1f}s)".format(
            n, n, what, time.time() - t0))
