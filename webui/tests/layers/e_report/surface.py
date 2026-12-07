"""E 层（报表）接口适配：渲染 + CSV + 元信息规范化。

今日指向 ``scripts/report.py``（渲染）与 ``benchmark.py``（CSV 生成）；
物理重构时只改本文件的 import。
"""
import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))))
for _p in (_ROOT, os.path.join(_ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import benchmark  # noqa: E402
import report as _report  # noqa: E402

# 渲染（模板清单恰好 {basic, pipeline}；渲染不按引擎分叉）
render_scenario = _report.render_scenario
TEMPLATES = _report.TEMPLATES
normalize_meta = _report.normalize_meta
canonical_meta = _report.canonical_meta

# CSV（表头 = f(scenario)）与产物生成
write_scenario_csv = benchmark.write_scenario_csv
BASIC_CSV_HEADER = benchmark.BASIC_CSV_HEADER
PIPELINE_CSV_HEADER = benchmark.PIPELINE_CSV_HEADER
KVTEST_CSV_HEADER = benchmark.KVTEST_CSV_HEADER
