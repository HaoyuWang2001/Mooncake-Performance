"""P5.1：D 层产物 meta 必须携带 scenario/engine/deploy 三元身份。"""
import gzip
import json
import os
import sys
from types import SimpleNamespace

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import benchmark as bm   # noqa: E402
import report as rp      # noqa: E402


def test_canonical_meta_requires_three_axes():
    ok = {"scenario": "pipeline", "engine": "kvtest", "deploy": "ssh"}
    assert rp.canonical_meta(ok) == ok
    for key in ("scenario", "engine", "deploy"):
        bad = dict(ok)
        bad.pop(key)
        with pytest.raises(ValueError):
            rp.canonical_meta(bad)


def test_finalize_rejects_meta_without_identity(tmp_path):
    p = tmp_path / "partial.json.gz"
    with gzip.open(p, "wt", encoding="utf-8") as f:
        json.dump({"meta": {"config": "x"}, "sizes": {}}, f)
    with pytest.raises(ValueError):
        bm._finalize_partial(str(p), str(tmp_path))


def test_finalize_accepts_canonical_meta(tmp_path, monkeypatch):
    p = tmp_path / "partial.json.gz"
    meta = {"scenario": "pipeline", "engine": "python", "deploy": "ssh",
            "config": "x"}
    with gzip.open(p, "wt", encoding="utf-8") as f:
        json.dump({"meta": meta, "sizes": {}}, f)
    class Stub:
        @staticmethod
        def canonical_meta(m, where="x"):
            return m

        @staticmethod
        def finalize_digests(data, *a, **k):
            return data

        @staticmethod
        def reduce_monitors(*a, **k):
            return {}

        @staticmethod
        def reduce_monitor_sites(*a, **k):
            return {}

    monkeypatch.setattr(bm, "_report_module", lambda: Stub)
    out = bm._finalize_partial(str(p), str(tmp_path))
    assert out["meta"]["engine"] == "python"
    assert out["meta"]["deploy"] == "ssh"


def test_kvtest_meta_base_has_identity():
    args = SimpleNamespace(deploy="ssh", cluster="c.json",
                           global_cfg="g.json", profile="p.json")
    meta = bm._kvtest_report_meta_base({"protocol": "tcp"}, args, "cfg",
                                       "8MB")
    assert (meta["scenario"], meta["engine"], meta["deploy"]) == \
        ("pipeline", "kvtest", "ssh")
