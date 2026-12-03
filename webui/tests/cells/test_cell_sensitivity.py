"""格测试自检（门槛⑤）：证明共享断言与 golden 不是空转。

对应 Q11⑤：对「维度」做扰动应使对应格测试变红。这里对断言层做最小
扰动：缺键 / 旧口径 / golden 漂移必须被拒绝。
"""
import pytest

import benchmark as bm
import cell_support


def test_stats_schema_rejects_empty_products():
    with pytest.raises(AssertionError):
        cell_support.assert_stats_schema({})
    st = {"meta": {"rows": 1, "ts_from": 1, "ts_to": 2},
          "global": {"total": 1, "ok": 1, "fail": 0, "avg_ms": 1,
                     "min_ms": 1, "max_ms": 1, "p50_ms": 1, "p90_ms": 1,
                     "p95_ms": 1, "p99_ms": 1, "p999_ms": 1, "p9999_ms": 1}}
    for key in cell_support.STATS_TOP_KEYS:
        st.setdefault(key, {})
    cell_support.assert_stats_schema(st)          # 完整 schema 必须通过


def test_unified_contract_rejects_hist_only_and_missing_instances():
    hist = {"sizes": {cell_support.DS: {"pct_method": "hist"}},
            "instances": [{"iid": 0}]}
    with pytest.raises(AssertionError):
        cell_support.assert_unified_reduced(hist)
    no_inst = {"sizes": {cell_support.DS: {
        "pct_method": "hist+digest", "role_summaries": {}}}}
    with pytest.raises(AssertionError):
        cell_support.assert_unified_reduced(no_inst)


def test_golden_compare_detects_drift(tmp_path, monkeypatch):
    monkeypatch.setattr(cell_support, "GOLDEN_DIR", str(tmp_path))
    monkeypatch.setenv("MC_CELLS_RECORD", "1")
    cell_support.golden_compare("probe", {"a": 1})
    monkeypatch.delenv("MC_CELLS_RECORD")
    cell_support.golden_compare("probe", {"a": 1})
    with pytest.raises(AssertionError):
        cell_support.golden_compare("probe", {"a": 2})


def test_csv_headers_are_scenario_specific():
    assert bm.BASIC_CSV_HEADER != bm.KVTEST_CSV_HEADER
    assert "put_ratio" in bm.BASIC_CSV_HEADER
    assert "put_ratio" not in bm.KVTEST_CSV_HEADER
    assert "verify_failures" in bm.KVTEST_CSV_HEADER
