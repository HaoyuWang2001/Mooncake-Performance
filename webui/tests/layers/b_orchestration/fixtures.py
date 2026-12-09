"""B 层流程测试夹具：假 Runner / 记录式 D·E / ctx 工厂 / 模块句柄。

测试文件只经本模块与 surface 触达生产代码；猴补目标以模块句柄提供，
物理位置不进入 test_*.py。
"""
import os

import utils as utils_module

from moonperf.collection.interface import Collector
from moonperf.execution import RunOutcome, ScenarioFailed
from moonperf.orchestration import (background, finalize, lifecycle,
                                    mainloop, postprocess, prerun)
from moonperf.report.interface import Reporter

StopRequested = lifecycle.StopRequested

# 猴补目标句柄（测试不写物理路径）
MODULES = {"mainloop": mainloop, "finalize": finalize,
           "lifecycle": lifecycle, "background": background,
           "postprocess": postprocess, "prerun": prerun}


class FakeRunner:
    """可编程 Runner：返回给定 outcome 或抛给定异常；记录 destroy 次数。"""

    def __init__(self, outcome=None, raises=None):
        self.outcome = outcome
        self.raises = raises
        self.runs = 0
        self.destroyed = 0

    def run(self, ctx, workload):
        self.runs += 1
        if self.raises is not None:
            raise self.raises
        return self.outcome

    def destroy(self, ctx):
        self.destroyed += 1


class RecordingCollector(Collector):
    """记录 reduce 调用；events 可选（与 RecordingReporter 共享以测跨对象顺序）。"""

    def __init__(self, events=None):
        self.events = events if events is not None else []
        self.calls = []

    def reduce(self, log_dir, *, early_stop=False):
        self.calls.append(("reduce", log_dir, early_stop))
        self.events.append("reduce")
        return os.path.join(log_dir, "reduced.json")


class RecordingReporter(Reporter):
    """记录 E 面调用；events 可选（与 RecordingCollector 共享）。"""

    def __init__(self, events=None):
        self.events = events if events is not None else []
        self.calls = []
        self.snapshots = []

    def write_workload_report(self, ctx, workload, log_dir,
                              cluster_snapshot, store_nodes, *, early=False):
        self.calls.append(("write_workload_report", log_dir, early))
        self.snapshots.append(cluster_snapshot)
        self.events.append("write_workload_report")
        return [{"cfg": workload["workload"]["name"], "instance": "TOTAL"}]

    def write_run_report(self, ctx, outcomes):
        self.calls.append(("write_run_report", [o.name for o in outcomes]))
        self.events.append("write_run_report")

    def cleanup_intermediates(self, ctx, failed):
        self.calls.append(("cleanup_intermediates", list(failed)))
        self.events.append("cleanup_intermediates")

    def rebuild(self, ts, run_specs):
        self.calls.append(("rebuild", ts))
        return 0


def make_workload(name, engine="python", scenario="basic", deploy="ssh"):
    return {"engine": engine, "scenario": scenario, "deploy": deploy,
            "workload": {"name": name, "path": "configs/x/" + name + ".json",
                         "cfg": {}}}


def make_outcome(name, *, sweep=None, artifacts=True, workload=None):
    return RunOutcome(
        name=name, workload=workload or make_workload(name),
        log_dir="/tmp/res/logs/" + name,
        sweep_target=sweep, has_artifacts=artifacts)


def make_ctx(**over):
    ctx = {
        "ts": "20261209-0000", "ts_dir": "/tmp/res", "deploy": "ssh",
        "dry_run": False,
        "flags": {"clean_up": False, "png": False},
        "cluster_snapshot": {"nodes": {}},
        "store_nodes": ["n1"],
        "matrix": None,
        "cluster": {"_deploy": "ssh", "nodes": {}},
        "globals": {},
    }
    ctx.update(over)
    return ctx


def make_run_specs(specs=None, **flags_over):
    """A 层冻结契约的最小样本：flags + 三通道原文 + 每 workload spec。"""
    flags = {
        "deploy": "ssh", "dry_run": False, "stop_file": None,
        "verbose": False, "profile": None,
        "cluster": "configs/_ssh/cluster.json",
        "global_cfg": "configs/_ssh/global.json",
        "result_dir": None, "monitor_mem": None, "monitor_urma": None,
    }
    flags.update(flags_over)
    channels = {
        "cluster": {"_deploy": "ssh",
                    "nodes": {"n1": {"ip": "10.0.0.1"}}},
        "global": {"master_type": "http", "master_addr": "1.2.3.4:9003",
                   "remote_dir": "/r", "remote_results_dir": "/r/res",
                   "mooncake_store_nodes": ["n1"]},
        "profile": None,
    }
    if specs is None:
        specs = [make_workload("w1")]
    return {"flags": flags, "channels": channels,
            "deploy": flags["deploy"], "specs": specs}
