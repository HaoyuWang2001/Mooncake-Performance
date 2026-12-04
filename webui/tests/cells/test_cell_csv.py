"""格 CSV 表头：由场景决定、跨引擎共享（Q21/Q31）。

- basic → BASIC_CSV_HEADER（python 现在即是；kvtest basic 到 P6 才有）
- pipeline → KVTEST_CSV_HEADER（kvtest 现在即是；python 在 P2 转绿）
"""
import json
import os

import benchmark as bm
import cell_support


def _write_cfg(tmp, name, cfg):
    path = os.path.join(tmp, name)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(cfg, f)
    return path


def test_cell_csv_header(cell_csv, tmp_path, monkeypatch, fake_sketch):
    tmp = str(tmp_path)
    engine, scenario = cell_csv["engine"], cell_csv["scenario"]

    if engine == "python" and scenario == "basic":
        cell_support.python_stats(
            tmp, "demo.benchmark_c1_t2_" + cell_support.DS, "client")
        cfg = cell_support.basic_csv_cfg("demo")
        cfg_path = _write_cfg(tmp, "demo.json", cfg)
        bm.write_scenario_csv(tmp, cfg, "20260101-0001", cfg_path,
                              None, None, result_dir=tmp)
        assert cell_support.csv_header(tmp, cfg_path) == bm.BASIC_CSV_HEADER
        return

    if engine == "python" and scenario == "pipeline":
        cell_support.run_cell(cell_csv, tmp_path, monkeypatch)
        cfg = cell_support.pipeline_csv_cfg()
        cfg_path = _write_cfg(tmp, "rank.json", cfg)
        bm.write_scenario_csv(tmp, cfg, "20260101-0001", cfg_path,
                              None, None, result_dir=tmp)
        assert cell_support.csv_header(tmp, cfg_path) == bm.KVTEST_CSV_HEADER
        return

    # kvtest：先走真实链路得到 reduced.json，再出 CSV
    cell_support.run_cell(cell_csv, tmp_path, monkeypatch)
    if scenario == "basic":
        cfg = cell_support.kvtest_basic_cfg()
        cfg_path = _write_cfg(tmp, "kvtest_basic.json", cfg)
        bm.write_scenario_csv(tmp, cfg, "20260101-0001", cfg_path,
                              None, None, result_dir=tmp)
        assert cell_support.csv_header(tmp, cfg_path) == bm.BASIC_CSV_HEADER
        return
    cfg = cell_support.kvtest_cfg()
    cfg_path = _write_cfg(tmp, "kvtest_demo.json", cfg)
    bm.write_scenario_csv(tmp, cfg, "20260101-0001", cfg_path,
                          None, None, result_dir=tmp)
    assert cell_support.csv_header(tmp, cfg_path) == bm.KVTEST_CSV_HEADER
