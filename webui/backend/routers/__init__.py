#!/usr/bin/env python3
"""webui/backend/routers — 按领域拆分的 API 路由聚合。

每个子模块暴露 ROUTES = [(method, pattern, fn), ...]；main.py 的 dispatch
按序匹配。fn 签名：fn(handler, query, **match.groupdict())。
"""
from . import (configs, instances, nodes, outputs, runs, schedule, system,
               workspace)

ROUTES = (system.ROUTES + workspace.ROUTES + configs.ROUTES + runs.ROUTES
          + instances.ROUTES + nodes.ROUTES + outputs.ROUTES
          + schedule.ROUTES)
