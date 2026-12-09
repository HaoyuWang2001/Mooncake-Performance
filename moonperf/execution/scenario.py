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

from moonperf.core import paths as core_paths
from moonperf.scenarios.basic import scenario as _basic
from moonperf.scenarios.pipeline import scenario as _pipeline


class Scenario:
    def plan(self, workload):
        """返回逻辑负载计划（纯数据，不触达节点）。"""
        ...

    def execute(self, ctx, workload, plan, engine, deploy):
        """本场景的流程脚本；返回执行结果（sweep_target / report_kwargs）。"""
        ...


def _hook(ctx, name, payload):
    fn = ctx.get(name)
    if fn is not None:
        fn(payload)


def _node_count(workload):
    cluster = (workload or {}).get("cluster") or {}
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
    target = _remove_target(plan)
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

    def execute(self, ctx, workload, plan, engine, deploy):
        plan.update(_coords(ctx, plan, "run_benchmark_basic.sh"))
        plan["sweep_target"] = _sweep_target(ctx, plan)
        deploy.remove_keys(ctx, workload, "pre-run", _remove_target(plan))
        engine.gen_data(ctx, plan, deploy)
        managed = [p for p in plan.get("processes") or []
                   if p.get("kind") == "managed"]
        if managed or plan.get("instances"):
            _execute_managed_windows(ctx, plan, engine, deploy)
        else:
            _execute_batch_windows(ctx, plan, engine, deploy)
        return _result(plan)


class Pipeline(Scenario):
    """多角色负载：按 size 交错，会合与栅栏，writers 先退出。"""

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

    def execute(self, ctx, workload, plan, engine, deploy):
        plan.update(_coords(ctx, plan, "run_benchmark_pipeline.sh"))
        plan["sweep_target"] = _sweep_target(ctx, plan)
        sizes = plan.get("sizes") or []
        processes = plan.get("processes") or []
        for ds in sizes:
            deploy.remove_keys(ctx, workload, "pre-run",
                               _remove_target(plan, ds=ds))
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
            engine.launch(ctx, plan_for_window, deploy, role="reader")
            _rendezvous(ctx, plan_for_window, "readers", ds)
            engine.launch(ctx, plan_for_window, deploy, role="writer")
            _rendezvous(ctx, plan_for_window, "writers", ds)
            engine.start(ctx, plan_for_window, deploy)
            _hook(ctx, "on_measure_start", {"size": ds})
            engine.wait(ctx, plan_for_window, deploy)
            engine.stop(ctx, plan_for_window, deploy)
            _hook(ctx, "on_window_end", {"size": ds})
            plan.setdefault("pids", []).extend(
                plan_for_window.get("pids") or [])
        return _result(plan)


# ---- 执行辅助 --------------------------------------------------------------

def _execute_batch_windows(ctx, plan, engine, deploy):
    for proc in plan.get("processes") or []:
        window = {"size": proc.get("size"),
                  "combo": (proc.get("clients"), proc.get("threads"))}
        _hook(ctx, "on_measure_start", window)
        engine.launch(ctx, dict(plan, processes=[proc]), deploy)
        _hook(ctx, "on_window_end", window)


def _execute_managed_windows(ctx, plan, engine, deploy):
    sizes = plan.get("sizes") or [None]
    entries = plan.get("instances") or []
    for ds in sizes:
        window = []
        for entry in entries:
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
        engine.launch(ctx, plan_for_window, deploy)
        engine.start(ctx, plan_for_window, deploy)
        _hook(ctx, "on_measure_start", {"size": ds})
        engine.wait(ctx, plan_for_window, deploy)
        engine.stop(ctx, plan_for_window, deploy)
        _hook(ctx, "on_window_end", {"size": ds})
        plan.setdefault("pids", []).extend(plan_for_window.get("pids") or [])


def _slot_node(plan, entry):
    workers = plan.get("workers") or [""]
    slot = int(entry.get("slot", 0) or 0)
    return workers[slot % len(workers)]


def _instance_log(plan, proc, ds):
    base = "{}/{}.benchmark_c1_t{}_{}".format(
        plan.get("remote_log_dir") or "", plan.get("name") or "",
        int(plan.get("reader_threads") or 1), ds)
    if proc.get("role") == "reader":
        return "{}.reader_{}_r{}_p{}.log".format(
            base, proc.get("node"), proc.get("index"), proc.get("port"))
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
    rendezvous.barrier(ctx, what, len(plan.get(role) or []), what=what)
