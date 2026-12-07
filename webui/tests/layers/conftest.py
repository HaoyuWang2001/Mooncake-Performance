"""层测试公共配置（L 系列）。

把仓库根与 ``scripts/`` 放进 sys.path，供 ``layers.<layer>.surface`` 适配器
导入被测实现。包结构沿 ``webui/tests/e2e/`` 先例（带 ``__init__.py``）。
"""
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(_HERE)))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
