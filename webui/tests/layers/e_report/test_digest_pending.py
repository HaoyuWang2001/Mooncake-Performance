#!/usr/bin/env python3
"""E-497：两阶段 reduce 的空 digest 容错。

零行角色（mock 读路径无数据）会产出空 REQ sketch：它不得进入待合并
列表，也不得让 strict finalize 合并失败；有行却缺 digest 仍是硬错误。
"""
import pytest

from layers.e_report import surface

pytestmark = pytest.mark.layer


def _empty_reader_stats():
    return {"meta": {"node": "n1", "role": "reader", "size": "1MB"},
            "global": {"ok": 0, "total": 0, "key_total": 0, "key_ok": 0},
            "histogram": {}, "digest": {"global": "AAAA", "k": 24},
            "summaries": [], "seconds": []}


def test_summary_skips_empty_digest_pending():
    pending = []
    surface._report._summary_of([_empty_reader_stats()],
                                defer_digests=True, pending=pending)
    assert pending == []


def test_finalize_skips_zero_row_scope():
    partial = {
        "meta": {},
        "sizes": {"1MB": {
            "summary": {"ok": 0, "total": 0},
            "role_summaries": {"reader": {"ok": 0, "total": 0}},
        }},
        "_digest_pending": {"k": 24,
                            "scopes": {"1MB": {"all": [], "reader": []}}},
    }
    out = surface._report.finalize_digests(partial)
    reader = out["sizes"]["1MB"]["role_summaries"]["reader"]
    assert "p9999_ms" not in reader or reader["p9999_ms"] is None


def test_finalize_strict_when_rows_but_no_digest():
    partial = {
        "meta": {},
        "sizes": {"1MB": {"summary": {"ok": 5, "total": 5}}},
        "_digest_pending": {"k": 24, "scopes": {"1MB": {"all": []}}},
    }
    with pytest.raises(RuntimeError, match="no digests"):
        surface._report.finalize_digests(partial)
