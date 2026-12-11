"""F 层 × A 层跨层一致性：继承链 API 的合并结果 == A loader 直接合并。

E-504（L5）：F 的 /api/config/chain 是配置维护弹窗的「第二口径」风险点；
本断言锁定它与 A 层唯一 loader 的合并结果逐键一致（F 只做展示，不重新
解释继承语义）。比较对象是生产 loader（moonperf.report.rebuild 借用 A 包内
实现的单配置入口），不是 A 层的测试 surface。
"""
import json
import os

import pytest

from layers.f_webui import fixtures
from moonperf.report.rebuild import load_scenario_config

pytestmark = pytest.mark.layer

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

LEAF = "configs/python/basic/zz-f-chain.json"
LEAF_CFG = {"operation": "put", "work_mode": "put",
            "data_size": ["64KB"],
            "params": [{"num_clients": 1, "num_threads": 1}]}


def _write_leaf():
    path = os.path.join(ROOT, LEAF)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(LEAF_CFG, f)
    return path


def test_chain_effective_matches_a_loader(monkeypatch, tmp_path):
    path = _write_leaf()
    try:
        api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
        with guard:
            code, d = api.req("GET", "/api/config/chain?path=" + LEAF)
        assert code == 200 and d["inherits"] is True
        assert d["category"] == "configs"
        paths = [lv["path"] for lv in d["levels"]]
        assert paths[0] == "configs/_configs.json"
        assert "configs/python/_configs.json" in paths
        assert "configs/python/basic/_configs.json" in paths
        assert paths[-1] == LEAF and d["levels"][-1]["kind"] == "self"

        chain_effective = json.loads(d["effective"])
        loader = load_scenario_config(path)
        # A loader 会把 engine/scenario 钉死（值来自继承碎片，与 F 相同）；
        # 生产 loader 不注入其它键——逐键相等。
        assert chain_effective["engine"] == "python"
        assert chain_effective["scenario"] == "basic"
        assert chain_effective == loader, (
            "F 的 chain 合并与 A loader 出现第二口径：{} vs {}".format(
                chain_effective, loader))
    finally:
        if os.path.isfile(path):
            os.remove(path)


def test_chain_non_inheriting_config(monkeypatch, tmp_path):
    """categories 之外的配置（configs/ 根下）：只有 self、无 effective。"""
    rel = "configs/zz-noninh.json"
    path = os.path.join(ROOT, rel)
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"note": "plain json"}, f)
        api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
        with guard:
            code, d = api.req("GET", "/api/config/chain?path=" + rel)
        assert code == 200
        assert d["inherits"] is False
        assert [lv["kind"] for lv in d["levels"]] == ["self"]
        assert d["effective"] == ""
        assert d["levels"][0]["content"].startswith("{")
    finally:
        if os.path.isfile(path):
            os.remove(path)
