#!/usr/bin/env python3
"""层测试共享合成输入：单一来源（复用 cells/cell_support.py 的构造器）。

层测试只消费这些确定性构造器：
- D 用它们产 map 产物（stats/summary 同 schema）；
- E 用 D 的 golden 输出（静态文件，双锚定）；
- F 用 E 的产物树。

不要在层套件里另写一套原始输入——口径漂移会同时毁掉 cells 与 layers
两套 golden。
"""
import importlib.util
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(_HERE))))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

_CELL_SUPPORT = os.path.join(ROOT, "webui", "tests", "cells", "cell_support.py")
_spec = importlib.util.spec_from_file_location(
    "layers_cell_support", _CELL_SUPPORT)
_cells = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_cells)

# 固定夹具参数（与 cells 同值）
DS = _cells.DS
START = _cells.START
WARM = _cells.WARM
FIXED_CLOCK = _cells.FIXED_CLOCK

# 共享断言（产物契约）
assert_stats_schema = _cells.assert_stats_schema
assert_unified_reduced = _cells.assert_unified_reduced

# 合成原始输入 / 引擎产物构造器
python_stats = _cells.python_stats
kvtest_products = _cells.kvtest_products
kvtest_partial = _cells.kvtest_partial

# 场景配置夹具
basic_csv_cfg = _cells.basic_csv_cfg
pipeline_csv_cfg = _cells.pipeline_csv_cfg
kvtest_cfg = _cells.kvtest_cfg
kvtest_basic_cfg = _cells.kvtest_basic_cfg

# CSV / 渲染辅助
csv_header = _cells.csv_header
render_fixed = _cells.render_fixed
