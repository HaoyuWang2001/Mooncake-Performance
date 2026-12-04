"""P5 B2 边界：旧产物（mode=kvtest，无 scenario/engine）的兼容读取。

这些测试先锁定「删除前」的行为：旧 meta 仍被归一化为 pipeline 形态 +
kvtest 引擎。B2 删除归一化时，本文件应改为显式拒绝（旧 run 不迁移，Q14）。
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import report as rp  # noqa: E402


def test_legacy_meta_mode_kvtest_is_normalised():
    # 旧 run：引擎写在形态槽位（mode=kvtest），无 scenario/engine
    assert rp._scenario_of({"mode": "kvtest"}) == "pipeline"
    assert rp._engine_of({"mode": "kvtest"}) == "kvtest"
    # 旧 run 也可能只有 engine=kvtest（无 mode/scenario）
    assert rp._scenario_of({"engine": "kvtest"}) == "pipeline"
    assert rp._engine_of({"engine": "kvtest"}) == "kvtest"


def test_new_meta_shape_is_authoritative():
    meta = {"scenario": "pipeline", "engine": "kvtest"}
    assert rp._scenario_of(meta) == "pipeline"
    assert rp._engine_of(meta) == "kvtest"
    assert rp._scenario_of({"scenario": "basic", "engine": "python"}) == "basic"
    # 旧 mode 不得覆盖显式 scenario
    assert rp._scenario_of({"scenario": "basic", "mode": "kvtest"}) == "basic"
