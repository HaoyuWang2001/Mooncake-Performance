"""一次性 dual->split 迁移器（Q27/Q29）：显式、dry-run 默认、kvtest 不动。"""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import migrate_dual_configs as mig  # noqa: E402


def _dual_cfg():
    return {
        "scenario": "pipeline", "base_qps": 105, "notify_count": 10,
        "client": {"count_per_node": 2, "port_base": 9301},
        "writer": {"operation": "upsert_from", "notify_threads": 10},
        "reader": {"operation": "get_buffer", "num_threads": 1},
        "data_size": ["8MB"],
    }


def test_migrate_dual_to_split():
    out = mig.migrate(_dual_cfg(), offset=100)
    assert "client" not in out
    assert out["writer"]["count_per_node"] == 2
    assert out["reader"]["count_per_node"] == 2
    assert out["writer"]["port_base"] == 9301
    assert out["reader"]["port_base"] == 9401
    assert out["writer"]["operation"] == "upsert_from"


def test_migrate_keeps_kvtest_split_pod_and_no_client():
    kv = dict(_dual_cfg(), scenario="kvtest")
    assert mig.migrate(kv) is None
    plain = dict(_dual_cfg())
    plain.pop("client")
    assert mig.migrate(plain) is None


def test_migrate_rejects_colliding_port_bases():
    cfg = _dual_cfg()
    cfg["reader"] = dict(cfg["reader"], port_base=9301)
    with pytest.raises(SystemExit):
        mig.migrate(cfg, offset=0)
