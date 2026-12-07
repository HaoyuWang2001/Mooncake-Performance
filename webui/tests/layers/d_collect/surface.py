"""D 层（收集）接口适配：map / partial reduce / finalize。

今日指向 ``scripts/logstats.py``、``scripts/kvtest_partial_reduce.py`` 与
``benchmark.py`` 的 finalize；物理重构时只改本文件的 import。
"""
import importlib.util
import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))))
for _p in (_ROOT, os.path.join(_ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import benchmark  # noqa: E402
import logstats   # noqa: E402

# 实例级 map（stats + csvstats 同契约）
compute_stats = logstats.compute_stats
python_map_instance = logstats.python_map_instance
kvtest_map_instance = logstats.kvtest_map_instance
have_sketch = logstats.have_sketch

# 控制器侧 partial reduce（job: dir/out/ds/meta/instances）
_PARTIAL = os.path.join(_ROOT, "scripts", "kvtest_partial_reduce.py")
_spec = importlib.util.spec_from_file_location(
    "layers_partial_reduce", _PARTIAL)
_partial = importlib.util.module_from_spec(_spec)
# 注册到 sys.modules：inspect.getmodule() 依据 __module__ 查表，未注册会
# 返回 None（surface 映射测试依赖它定位物理文件）。
sys.modules.setdefault("layers_partial_reduce", _partial)
_spec.loader.exec_module(_partial)
partial_reduce_run = _partial.run

# finalize（partial → reduced；今日在 benchmark.py）
finalize_partial = benchmark._finalize_partial
kvtest_finalize_stage = benchmark._kvtest_finalize_stage
