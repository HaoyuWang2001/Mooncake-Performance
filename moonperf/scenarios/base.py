"""Scenario axis (basic | pipeline): load identity owns planning and units.

A scenario describes **what load runs**, never which engine or deployment:
- ``ROLES`` — the report/CSV roles it emits (basic: none; pipeline: writer+reader);
- ``plan(cfg, node_count)`` — process/runs plan;
- ``unit_of(path)`` — report unit (directory name + label + combo);
- ``data_size_list`` shared validation.

The registry is the only entry point; an unknown scenario is an explicit error
(no silent fallback).  This module must stay free of engine/deploy names so the
architecture census can enforce the separation.
"""
import importlib
import re

from moonperf.config._identity import (  # noqa: F401
    SCENARIO_NAMES, ScenarioError)

# 文件名约定：所有引擎/场景共用的 size 与 basic combo 解析。
LOG_SIZE_RE = re.compile(r"_(\d+(?:\.\d+)?)(KB|MB|GB)(?=[._]|$)", re.I)
UNIT_COMBO_RE = re.compile(r"benchmark_c(\d+)_t(\d+)")


def get(name):
    """Return the scenario module for *name*; unknown -> ScenarioError."""
    if name not in SCENARIO_NAMES:
        raise ScenarioError("unknown scenario {!r} (choose {})".format(
            name, "/".join(SCENARIO_NAMES)))
    return importlib.import_module("moonperf.scenarios.{}.scenario".format(name))


def data_size_list(cfg):
    """Validate and return the scenario's data_size entries."""
    raw = cfg.get("data_size")
    if not isinstance(raw, list) or not raw:
        raise ScenarioError(
            'data_size must be a non-empty array, e.g. ["8MB"] '
            'or ["128KB", "1MB", "4MB", "8MB"] (got {})'.format(raw))
    return [str(s) for s in raw]


def scenario_params(cfg, work_mode):
    """env.sh 的 BENCH_*/SETUP_* 负载键（benchmark.py 同逻辑副本）。

    data_size 是 sweep 列表；env 变量只携带首项作兜底，逐窗口的实际大小经
    generate-data 的 --data-size 与 value.bin 长度到达客户端。
    """
    op = str(cfg.get("operation", ""))
    return {
        "BENCH_SCENARIO": cfg["scenario"],
        "BENCH_WORK_MODE": work_mode,
        "BENCH_OPERATION": op,
        "SETUP_PROTOCOL": cfg["protocol"],
        "BENCH_KEY_PREFIX": cfg.get("key_prefix", "mc_bench"),
        "BENCH_KEY_COUNT": str(cfg.get("key_count", 1000)),
        "BENCH_DATA_SIZE": data_size_list(cfg)[0],
        "BENCH_BATCH_SIZE": str(cfg.get("batch_size", 1)) if (
            op in ("put_batch", "get_batch")
            or any(s in ("put_batch", "get_batch") for s in op.split("/"))
        ) else "",
        "BENCH_PUT_RATIO": str(cfg.get("put_ratio", "")) if "/" in op else "",
        "BENCH_DURATION": str(cfg.get("duration", 0)),
        "BENCH_WARMUP_DURATION": str(cfg.get("warmup", {}).get("duration", 0)),
        # per-client core count for NUMA-aware sharding (0/unset = whole
        # node); the runner assigns each client its NUMA + slice index
        "ORCH_CPU_SHARD": str(cfg.get("cpu_shard", 0) or 0),
    }


def parse_unit(path):
    """(size, c, t) decoded from a stats/trace file name (best effort)."""
    base = str(path).rsplit("/", 1)[-1]
    size = None
    m = LOG_SIZE_RE.search(base)
    if m:
        size = (m.group(1) + m.group(2)).upper()
    mc = UNIT_COMBO_RE.search(base)
    c = t = None
    if mc:
        c, t = int(mc.group(1)), int(mc.group(2))
    return size, c, t


def plan(name, cfg, node_count=1):
    return get(name).plan(cfg, node_count)


def runs(name, cfg):
    return get(name).runs(cfg)


def unit_of(name, path):
    return get(name).unit_of(path)


def unit_groups(name, paths):
    """Group file paths by report unit, preserving discovery order."""
    out = {}
    for p in paths:
        key, unit_name, label, c, t, size = unit_of(name, p)
        u = out.get(key)
        if u is None:
            u = out[key] = {"paths": [], "name": unit_name, "label": label,
                            "c": c, "t": t, "size": size}
        u["paths"].append(p)
    return out
