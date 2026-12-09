"""pytest bootstrap: keep loopback traffic out of any HTTP proxy.

The test suite starts real local servers (WebUI backend, mock etcd gateway)
on 127.0.0.1:<random port> and talks to them through urllib. Python's urllib
only honours literal host entries in no_proxy (no "127.*" wildcards), so on
machines whose proxy environment uses that syntax (common in WSL) every
loopback request would be sent to the proxy and fail with 502 / empty
bodies. Prepending the loopback names here makes the suite independent of
the surrounding shell/IDE environment.
"""
import os

_LOOPBACK = ("127.0.0.1", "localhost")
for _key in ("no_proxy", "NO_PROXY"):
    _entries = [e for e in os.environ.get(_key, "").split(",") if e]
    _missing = [h for h in _LOOPBACK if h not in _entries]
    if _missing:
        os.environ[_key] = ",".join(_missing + _entries)

# ---------------------------------------------------------------------------
# Shared test doubles
# ---------------------------------------------------------------------------
import base64 as _b64
import json as _json
import math as _math
import sys as _sys

import pytest as _pytest

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
for _p in (_ROOT, os.path.join(_ROOT, "scripts")):
    if _p not in _sys.path:
        _sys.path.insert(0, _p)


class _StubSketch(object):
    def __init__(self, vals):
        self.vals = list(vals or [])

    def update(self, value):
        self.vals.append(float(value))

    def merge(self, other):
        self.vals.extend(other.vals)

    def serialize(self):
        return _json.dumps(self.vals).encode("ascii")


class FakeSketch(object):
    """Datasketches stand-in for tests (exact nearest-rank quantiles).

    The real REQ sketch is a tail approximation; a plain sorted list keeps
    the two-stage pipeline (pod map -> partial -> finalize) fully testable
    on machines without the datasketches wheel installed."""

    FMT = "fake-sketch"

    def available(self):
        return True

    def resolve_k(self, value):
        try:
            return max(4, min(512, int(value)))
        except (TypeError, ValueError):
            return 24

    def make(self, k=None):
        return _StubSketch([])

    def update(self, sketch, value):
        if sketch is not None and value is not None:
            sketch.update(float(value))

    def serialize(self, sketch):
        if sketch is None:
            return None
        return _b64.b64encode(sketch.serialize()).decode("ascii")

    def _decode(self, data):
        return _StubSketch(_json.loads(_b64.b64decode(data.encode("ascii"))))

    def merge(self, items, k=None):
        out = _StubSketch([])
        for item in items or []:
            if item:
                out.vals.extend(self._decode(item).vals)
        return out

    def quantile(self, sketch, q):
        if sketch is None or not sketch.vals:
            return None
        vals = sorted(sketch.vals)
        idx = min(len(vals) - 1, max(0, int(_math.ceil(q * len(vals))) - 1))
        return vals[idx]

    def quantile_from(self, items, q, k=None):
        return self.quantile(self.merge(items), q)

    def relative_error(self, sketch):
        return 0.1

    def is_tail(self, q):
        return float(q) > 0.95


@_pytest.fixture
def fake_sketch(monkeypatch):
    import logstats as _ls
    monkeypatch.setattr(_ls, "_qt", FakeSketch())
    yield FakeSketch()

def pytest_collection_modifyitems(config, items):
    """① E2E 门控：仅当 CLI -m 显式含 e2e 才收集（默认不跑重测试）；
    ② 按 registry.json 给每个测试打模块 marker（改哪测哪）。

    registry 是唯一规则源：test -> module 的映射来自各规则的 unit 列表。
    未登记的测试保持无 marker（test_registry 的孤儿检查会红灯）。"""
    import json as _json
    import os as _os
    expr = str(config.getoption("markexpr") or "")
    want_e2e = "e2e" in expr
    reg_path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)),
                             "registry.json")
    try:
        with open(reg_path, "r", encoding="utf-8") as f:
            reg = _json.load(f)
    except (OSError, ValueError):
        reg = None
    mod_of = {}
    if reg:
        for rule in reg.get("rules") or []:
            for t in rule.get("unit") or []:
                mod_of.setdefault(t, rule.get("module"))
    keep = []
    for item in items:
        if "e2e" in item.keywords and not want_e2e:
            continue                       # E2E 默认不收集
        name = item.name.split("[")[0]
        mod = mod_of.get(name)
        if mod:
            item.add_marker(getattr(_pytest.mark, mod))
        keep.append(item)
    items[:] = keep


# ---------------------------------------------------------------------------
# 旧单体测试的兼容层（集中于此；随测试迁移到新面或退役逐项删除）。
# L1b 删除了 benchmark 的 re-export（A 唯一入口裁定），存量测试仍以
# ``bm.<name>`` 访问这些叶子；此处把调用接到 A 的包内实现。
# ---------------------------------------------------------------------------
import sys as _sys  # noqa: E402

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
if _ROOT not in _sys.path:
    _sys.path.insert(0, _ROOT)

import benchmark as _bm  # noqa: E402

from moonperf.config import _cli as _a_cli  # noqa: E402
from moonperf.config import _workload as _a_workload  # noqa: E402


def _compat_load(cfg_path, configs_root=None, engine=None):
    if not configs_root:
        return _a_workload._load(cfg_path, engine=engine)
    previous = os.environ.get("MC_CONFIGS_INHERIT_ROOT")
    os.environ["MC_CONFIGS_INHERIT_ROOT"] = configs_root
    try:
        return _a_workload._load(cfg_path, engine=engine)
    finally:
        if previous is None:
            os.environ.pop("MC_CONFIGS_INHERIT_ROOT", None)
        else:
            os.environ["MC_CONFIGS_INHERIT_ROOT"] = previous


for _name, _value in {
    "load_scenario_config": _compat_load,
    "collect_config_files": _a_workload._collect,
    "parse_arguments": _a_cli._parse,
    "_deep_merge": _a_workload._deep_merge,
}.items():
    if not hasattr(_bm, _name):
        setattr(_bm, _name, _value)
