"""格测试夹具：matrix.json 驱动的 8 路参数化（Q9/Q24）。

- `cell`：全部 8 格（声明类测试）
- `cell_supported`：跳过 declared unsupported 的格
- `cell_unified`：同上；python 格按目标契约 xfail-strict（P2 转绿后移除）
- `cell_csv`：同上；python pipeline 的 KVTEST 表头 xfail-strict（P2 转绿）
"""
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import cell_support  # noqa: E402


def _params(skip_unsupported=False, xfail=None, reason=""):
    out = []
    for c in cell_support.matrix():
        if skip_unsupported and not c["supported"]:
            out.append(pytest.param(
                c, id=c["id"],
                marks=pytest.mark.skip(reason=c["reason"])))
            continue
        marks = []
        if xfail and xfail(c):
            marks.append(pytest.mark.xfail(strict=True, reason=reason))
        out.append(pytest.param(c, id=c["id"], marks=marks))
    return out


def pytest_generate_tests(metafunc):
    if "cell" in metafunc.fixturenames:
        metafunc.parametrize("cell", _params())
    if "cell_supported" in metafunc.fixturenames:
        metafunc.parametrize("cell_supported", _params(skip_unsupported=True))
    if "cell_unified" in metafunc.fixturenames:
        metafunc.parametrize("cell_unified", _params(
            skip_unsupported=True,
            xfail=lambda c: c["engine"] == "python",
            reason="P2 目标：python 统一产物（csvstats/partial/reduced）"))
    if "cell_csv" in metafunc.fixturenames:
        metafunc.parametrize("cell_csv", _params(
            skip_unsupported=True,
            xfail=lambda c: (c["engine"] == "python"
                             and c["scenario"] == "pipeline"),
            reason="P2 目标：pipeline CSV 采用 KVTEST_CSV_HEADER"))


@pytest.fixture(scope="session")
def echarts():
    return cell_support.ECHARTS
