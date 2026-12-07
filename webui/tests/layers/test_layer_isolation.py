#!/usr/bin/env python3
"""L0 / E-476：层间隔离——层测试只依赖本层 surface 与 layers._shared。

禁止在 ``layers/<layer>/test_*.py`` 中 import 其它层的包
（``layers.<other>``）。根级测试（surface 映射/冒烟/隔离本身）不受此限，
它们按设计需要覆盖全部层。

夹具单向链的测试侧体现：跨层只消费下层产物文件（经 ``_shared`` 的
静态夹具），不 import 下层生产代码。
"""
import ast
import os

import pytest

pytestmark = pytest.mark.layer

HERE = os.path.dirname(os.path.abspath(__file__))
SHARED = "_shared"


def _layer_dirs():
    return sorted(
        name for name in os.listdir(HERE)
        if os.path.isdir(os.path.join(HERE, name))
        and not name.startswith("_") and name != "__pycache__")


def _module_refs(path):
    """返回文件里绝对 import 的模块名列表（相对 import 天然属于本包）。"""
    with open(path, encoding="utf-8") as f:
        tree = ast.parse(f.read(), filename=path)
    refs = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            refs.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            refs.append(node.module or "")
    return refs


def test_layer_tests_do_not_import_other_layers():
    violations = []
    for layer in _layer_dirs():
        base = os.path.join(HERE, layer)
        for name in sorted(os.listdir(base)):
            if not (name.startswith("test_") and name.endswith(".py")):
                continue
            path = os.path.join(base, name)
            for ref in _module_refs(path):
                if not ref.startswith("layers."):
                    continue
                target = ref.split(".")[1]
                if target in (layer, SHARED):
                    continue
                violations.append(
                    (os.path.relpath(path, HERE), ref))
    assert not violations, "层测试 import 了其它层：\n  " + "\n  ".join(
        "{}: {}".format(p, r) for p, r in violations)
