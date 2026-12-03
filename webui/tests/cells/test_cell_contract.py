"""格统一产物契约：map → csvstats → partial → finalize → reduced → render。

目标态（Q22）：两引擎的产物集逐级一致；python 格在 P2 前按预期失败
（xfail-strict，转绿后移除标记）。
"""
import os

import cell_support


def test_cell_unified_artifacts(cell_unified, tmp_path, monkeypatch,
                                fake_sketch):
    out = cell_support.run_cell(cell_unified, tmp_path, monkeypatch)

    # 1) 每个 stats 产物必须有同名的 csvstats 兄弟（逐实例 CSV 的来源）
    for stats in out["stats"]:
        sibling = stats[:-len(".stats.json")] + ".csvstats.json"
        assert os.path.isfile(sibling), (
            "{}: map 未产出 csvstats（{}）".format(
                cell_unified["id"], os.path.basename(sibling)))

    # 2) partial（尾部延后）→ finalize 后 reduced.json（尾部回填）
    assert out["partial"] and os.path.isfile(out["partial"])
    assert out["reduced"] and os.path.isfile(out["reduced"])
    cell_support.assert_unified_reduced(out["data"])

    # 3) 单元报表三件套
    unit_dir = os.path.dirname(out["reduced"])
    for path in (out["html"], out["datajs"],
                 os.path.join(unit_dir, "meta.json")):
        assert os.path.isfile(path), path
