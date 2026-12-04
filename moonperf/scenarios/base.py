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

SCENARIO_NAMES = ("basic", "pipeline")

# 文件名约定：所有引擎/场景共用的 size 与 basic combo 解析。
LOG_SIZE_RE = re.compile(r"_(\d+(?:\.\d+)?)(KB|MB|GB)(?=[._]|$)", re.I)
UNIT_COMBO_RE = re.compile(r"benchmark_c(\d+)_t(\d+)")


class ScenarioError(RuntimeError):
    """Explicit scenario error (unknown name / invalid plan)."""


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
