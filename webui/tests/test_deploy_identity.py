"""P1：部署为显式键（deploy ∈ {k8s, ssh}），唯一事实源 + 旧字段显式拒绝。

覆盖：
- moonperf.registry：8 格齐全、kvtest×basic 显式 unsupported；
- CLI：--ssh/--k8s -> args.deploy，args 不再有 mode；
- WebUI：flags.deploy 唯一入口，flags.mode 显式 400；
- meta：报表 meta 写 deploy（python 单元与 kvtest 基座）；
- 实例快照：resolve_effective_flags 补全 deploy 并拒绝 mode。
"""
import os
import sys
from types import SimpleNamespace

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import benchmark as bm  # noqa: E402
import moonperf.registry as reg  # noqa: E402
from webui.backend import inst_snapshot  # noqa: E402
from webui.backend.routers import runs as runs_mod  # noqa: E402


def test_registry_declares_eight_cells():
    assert len(reg.CELLS) == 8
    assert {(e, s, d) for e in reg.ENGINES for s in reg.SCENARIOS
            for d in reg.DEPLOYS} == set(reg.CELLS)
    assert reg.unsupported_cells() == [
        ("kvtest", "basic", "k8s"), ("kvtest", "basic", "ssh")]
    assert len(reg.supported_cells()) == 6


def test_cli_sets_explicit_deploy():
    for flag, want in (("--ssh", "ssh"), ("--k8s", "k8s")):
        args, _paths = bm.parse_arguments(
            [flag, "--config", "configs/python/pipeline/demo/simple_rank.json",
             "--cluster", "configs/_{}/cluster.example.json".format(want),
             "--global", "configs/_{}/global.example.json".format(want),
             "--profile", "configs/_{}/profile.example.json".format(want)])
        assert args.deploy == want
        assert not hasattr(args, "mode")


def test_webui_flags_deploy_and_rejects_mode():
    body = {"selector": {"files": ["configs/python/pipeline/demo/simple_rank.json"]},
            "flags": {"deploy": "k8s",
                      "cluster": "configs/_k8s/cluster.example.json",
                      "global": "configs/_k8s/global.example.json",
                      "profile": "configs/_k8s/profile.example.json"}}
    argv = runs_mod._build_run_argv(body)
    assert "--k8s" in argv
    with pytest.raises(runs_mod.ApiError):
        runs_mod._build_run_argv({"selector": body["selector"],
                                  "flags": {"mode": "k8s"}})
    with pytest.raises(runs_mod.ApiError):
        runs_mod._build_cleanup_argv({"flags": {"mode": "ssh"}})


def test_snapshot_effective_flags_deploy_and_rejects_mode():
    out = inst_snapshot.resolve_effective_flags({"deploy": "k8s"})
    assert out["deploy"] == "k8s"
    assert out["cluster"] == "configs/_k8s/cluster.json"
    with pytest.raises(inst_snapshot.SnapshotError):
        inst_snapshot.resolve_effective_flags({"mode": "ssh"})


def test_report_meta_carries_deploy():
    args = SimpleNamespace(deploy="ssh", cluster="configs/_ssh/cluster.json",
                           global_cfg="configs/_ssh/global.json",
                           profile="configs/_ssh/profile.json")
    meta = bm._kvtest_report_meta_base(
        {"scenario": "pipeline", "engine": "kvtest", "protocol": "tcp"},
        args, "cfg", "8MB")
    assert meta["deploy"] == "ssh"
