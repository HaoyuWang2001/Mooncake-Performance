"""P3 B4：runner 行为契约（阶段顺序 + 失败清理 + 三场景 dry-run）。

先锁行为再迁移主体：三个 runner 的阶段顺序是公开契约；失败路径必须清理
并标记 `_fail_reported`；basic/pipeline/kvtest 必须都能走到 dry-run 完成。
"""
import json
import os
import re
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import benchmark as bm


def _stage_labels(fn):
    src = open(os.path.join(ROOT, "benchmark.py"), encoding="utf-8").read()
    body = src[src.index("def {}(".format(fn)):]
    nxt = re.search(r"\ndef \w+\(", body[10:])
    if nxt:
        body = body[:nxt.start() + 10]
    return re.findall(r'stages\.enter\("([^"]*)"', body)


def _assert_order(labels, expected):
    """Prefix match (formatted stage labels carry ``{}`` placeholders)."""
    pos = -1
    for item in expected:
        hit = [i for i, lab in enumerate(labels)
               if i > pos and lab.startswith(item)]
        if not hit:
            raise AssertionError(
                "stage order broken: {} not found after {} in {}".format(
                    item, pos, labels))
        pos = hit[0]
    return pos


def test_basic_stage_order_contract():
    labels = _stage_labels("run_basic_scenario")
    _assert_order(labels, [
        "configmap/scripts", "deploy pods", "stage scripts",
        "remove-keys (pre-run)", "remove-keys (config end)"])
    assert any(x.startswith("benchmark (") for x in labels), labels
    assert any(x.startswith("generate-data (") for x in labels), labels


def test_pipeline_stage_order_contract():
    labels = _stage_labels("run_pipeline_scenario")
    _assert_order(labels, [
        "configmap/scripts", "deploy pods", "stage scripts",
        "remove-keys (pre-run, ", "launch readers (",
        "rendezvous (readers, ", "launch writers (",
        "rendezvous (writers, ", "/start (", "measurement (",
        "collect (writers, ", "collect (readers, ",
        "remove-keys (config end)"])


def test_kvtest_stage_order_contract():
    labels = _stage_labels("run_kvtest_scenario")
    _assert_order(labels, [
        "configmap/scripts", "deploy client pods", "stage scripts",
        "push binary", "remove-keys (pre-run, ", "launch ",
        "health gate (", "/start (", "measurement (", "/stop (",
        "wait exit (", "collect artifacts (",
        "remove-keys (config end)"])


def test_failure_paths_clean_up_and_mark_reported():
    expect = {
        "run_basic_scenario": "cleanup_pods(",
        "run_pipeline_scenario": "fail_cleanup_pipeline(",
        "run_kvtest_scenario": "fail_cleanup_kvtest(",
    }
    for fn, cleanup in expect.items():
        src = open(os.path.join(ROOT, "benchmark.py"),
                   encoding="utf-8").read()
        body = src[src.index("def {}(".format(fn)):]
        nxt = re.search(r"\ndef \w+\(", body[10:])
        if nxt:
            body = body[:nxt.start() + 10]
        assert "_scenario_failure_report(" in body, fn
        assert cleanup in body, fn
        assert '_fail_reported"] = True' in body, fn
        assert "stages.history" in body, fn


@pytest.mark.parametrize("cfg", [
    "mock/smoke/put.json",
    "mock/smoke/pipeline.json",
    "configs/kvtest/pipeline/demo/simple_kvtest.json",
])
def test_all_runners_reach_dry_run_complete(tmp_path, cfg):
    """新入口 main.py 的 dry-run 契约（三场景都必须 rc=0 且无 [FAIL]）。"""
    cluster = os.path.join(ROOT, "configs", "_ssh", "cluster.json")
    glob_path = os.path.join(ROOT, "configs", "_ssh", "global.json")
    profile = os.path.join(ROOT, "configs", "_ssh", "profile.json")
    if not all(os.path.isfile(p) for p in (cluster, glob_path, profile)):
        pytest.skip("需要本机 configs/_ssh 部署配置（lab 环境）")
    with open(glob_path, encoding="utf-8") as f:
        g = json.load(f)
    if not g.get("store_total_size"):
        g["store_total_size"] = "1GB"
    if not g.get("etcd_endpoints"):
        g["etcd_endpoints"] = "etcd://127.0.0.1:1"
    gpath = os.path.join(str(tmp_path), "global.json")
    with open(gpath, "w", encoding="utf-8") as f:
        json.dump(g, f)
    proc = subprocess.run(
        [sys.executable, "main.py", "--ssh", "--dry-run",
         "-f", cfg, "--cluster", cluster, "--global", gpath,
         "--profile", profile],
        cwd=ROOT, capture_output=True, text=True, timeout=180)
    out = proc.stdout + proc.stderr
    assert proc.returncode == 0, out[-3000:]
    assert "[FAIL]" not in out, out[-3000:]
    assert "Traceback" not in out, out[-3000:]


def test_core_path_layout_is_shared_and_unchanged():
    from moonperf.core import paths as cp
    # ssh 通道：remote_dir / remote_results_dir 原样拼接
    assert cp.remote_layout(
        {"remote_dir": "/r", "remote_results_dir": "/rr"}, "ts") == (
            "/r", "/r/scripts", "/rr/ts/logs")
    # pod 工作区：整轮隔离在 workspace 内
    assert cp.remote_layout({"_pod_workspace": "/ws"}, "ts") == (
        "/ws", "/ws/scripts", "/ws/logs/ts")
    # benchmark 包装保持旧返回值（runner 脚本名仍由场景层提供）
    assert bm.scenario_paths(
        {"remote_dir": "/r", "remote_results_dir": "/rr"}, "ts", "cfg",
        "/out") == (
            "/r", "/r/scripts", "/rr/ts/logs",
            "/r/scripts/run_benchmark_basic.sh",
            "/r/scripts/run_benchmark_pipeline.sh", "/out/logs/cfg")
    assert bm.remote_profiling_dir("/logs/ts", "cfg") == \
        "/logs/ts/profiling/cfg"


def test_core_worker_set_and_multi_role_validation():
    from moonperf.core import workers as cw
    is_k8s, names = cw.cluster_workers(
        {"nodes": {"b": {}, "a": {}, "_x": {}}}, False, lambda *a: [])
    assert is_k8s is False and names == ["a", "b"]
    is_k8s, names = cw.cluster_workers(
        {"_controller": {}}, True, lambda c, d: ["n2", "n1"])
    assert is_k8s is True and names == ["n2", "n1"]
    with pytest.raises(RuntimeError):
        cw.cluster_workers({"nodes": {}}, False, lambda *a: [])
    plan = {"writers": [{"slot": 0}, {"slot": 1}],
            "readers": [{"slot": 0}, {"slot": 1}], "notify_count": 1}
    cw.attach_nodes(plan, ["n1", "n2"])
    assert plan["writers"][1]["node"] == "n2"
    assert plan["readers"][0]["node"] == "n1"
    cw.validate_multi_role_plan(plan, {"duration": 30}, "pipeline")
    for bad in (0, 5):
        with pytest.raises(RuntimeError):
            cw.validate_multi_role_plan(
                dict(plan, notify_count=bad), {"duration": 30}, "pipeline")
    with pytest.raises(RuntimeError):
        cw.validate_multi_role_plan(plan, {"duration": 0}, "pipeline")
