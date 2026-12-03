"""格 map 产物 schema：两引擎必须产出同一个 stats.json（下游一致的前提）。"""
import json

import cell_support


def _stats_paths(cell, tmp):
    if cell["engine"] == "python":
        if cell["scenario"] == "basic":
            return [cell_support.python_stats(
                tmp, "demo.benchmark_c1_t2_" + cell_support.DS, "client")]
        rt = 2
        return [
            cell_support.python_stats(
                tmp, "rank.benchmark_c1_t{}_8MB.writer_n1_w1".format(rt),
                "writer"),
            cell_support.python_stats(
                tmp, "rank.benchmark_c1_t{}_8MB.reader_n1_r0_p9201".format(rt),
                "reader"),
        ]
    return [p["stats"] for p in cell_support.kvtest_products(
        tmp, cell["scenario"])]


def test_cell_map_product_schema(cell_supported, tmp_path, fake_sketch):
    paths = _stats_paths(cell_supported, str(tmp_path))
    assert paths, cell_supported["id"]
    for path in paths:
        with open(path, encoding="utf-8") as f:
            cell_support.assert_stats_schema(json.load(f))
