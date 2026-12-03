"""格报表：场景身份 + golden 逐字节（引擎无关，Q28/Q32/Q35）。"""
import os
import re

import cell_support


def _title(html_path):
    src = open(html_path, encoding="utf-8").read()
    m = re.search(r"<title>(.*?)</title>", src, re.S)
    assert m, "report.html 缺 <title>"
    return m.group(1)


def test_cell_report_identity(cell_supported, tmp_path, monkeypatch):
    out = cell_support.run_cell(cell_supported, tmp_path, monkeypatch)
    title = _title(out["html"])
    assert cell_support.DS in title, title
    if cell_supported["scenario"] == "pipeline":
        assert "Pipeline" in title, title
    else:
        assert "Pipeline" not in title, title
    assert os.path.isfile(out["datajs"]), out["datajs"]


def test_cell_report_golden(cell_supported, tmp_path, monkeypatch):
    out = cell_support.run_cell(cell_supported, tmp_path, monkeypatch)
    payload = cell_support.golden_payload(out, str(tmp_path))
    cell_support.golden_compare(cell_supported["id"], payload)
