#!/usr/bin/env python3
"""E2E 门控：mc-bench 命名空间探测按显式标记判定。

事故 20261201：gate 用 `"mc-bench" not in out`，而 kubectl 的 NotFound
报错文本本身就含 `mc-bench`，于是「命名空间不存在」被误判为「未就绪」，
E2E 全部静默 skip（-m e2e 永远 0 跑）。改为远端显式输出 PRESENT/ABSENT，
只认 ABSENT；ssh/kubectl 失败（空输出）按未就绪处理。
"""
import importlib.util
import os
import sys
import types

import pytest

_HERE = os.path.dirname(os.path.abspath(__file__))


def _conftest():
    path = os.path.join(_HERE, "e2e", "conftest.py")
    spec = importlib.util.spec_from_file_location("e2e_conftest", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_e2e_ns_gate_parses_explicit_markers():
    ns_absent = _conftest()._ns_absent
    assert ns_absent("ABSENT\n")
    assert ns_absent("Warning: x\nABSENT\n")     # 取最后一行标记
    assert not ns_absent("PRESENT\n")
    assert not ns_absent("")


def test_e2e_ns_gate_ignores_kubectl_notfound_text():
    """回归：kubectl NotFound 文本含 mc-bench，不能据此放行，也不能据此拦截。"""
    ns_absent = _conftest()._ns_absent
    err = ('Error from server (NotFound): namespaces "mc-bench" '
           'not found\n')
    assert not ns_absent(err)        # 无显式标记 -> 视为未就绪（保守）


def _conftest_pkg():
    """以包上下文加载 conftest（_run_k8s_lab 里有 `from .image_policy` 相对
    导入）。用一次性假包名并预置 image_policy stub，避免真连 lab。"""
    pkg_name = "e2e_conftest_pkg"
    pkg = types.ModuleType(pkg_name)
    pkg.__path__ = [os.path.join(_HERE, "e2e")]
    sys.modules[pkg_name] = pkg
    img = types.ModuleType(pkg_name + ".image_policy")
    img.target_image = lambda: "img:tag"
    img.snapshot_image = lambda: None
    img.controller_info = lambda: ("192.0.2.1", "/key")
    sys.modules[pkg_name + ".image_policy"] = img
    path = os.path.join(_HERE, "e2e", "conftest.py")
    spec = importlib.util.spec_from_file_location(pkg_name + ".conftest", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[pkg_name + ".conftest"] = mod
    spec.loader.exec_module(mod)
    return mod


class _FakeLab(object):
    """替换 _run_k8s_lab 的全部外部依赖，只保留被测的实例生命周期。"""

    def __init__(self, monkeypatch, mod, status, ts_dir, delete_raises=False):
        self.calls = []
        self.status = status
        self.ts_dir = ts_dir
        self.delete_raises = delete_raises
        monkeypatch.setattr(mod, "_req", self._req)
        monkeypatch.setattr(mod, "_mp_ok", lambda: True)
        monkeypatch.setattr(mod, "_ns_status", lambda: "ABSENT")
        monkeypatch.setattr(mod, "_rank_images", lambda key, ctl: ["img:tag"])
        monkeypatch.setattr(mod, "_sandbox_root", lambda: str(ts_dir))
        monkeypatch.setattr(mod, "_stage_config", lambda root, rel: rel)
        monkeypatch.setattr(mod, "_sandbox_head", lambda root: "abc")
        monkeypatch.setattr(mod, "_worktree_head", lambda: "abc")
        monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    def _req(self, method, url, payload=None):
        self.calls.append((method, url))
        if method == "POST" and url.endswith("/api/instances"):
            return {"instance": {"id": "i-test"}}
        if method == "POST" and url.endswith("/run"):
            return {"run": {"id": "r-test"}}
        if method == "GET" and "/api/runs/" in url:
            return {"run": {"status": self.status,
                            "ts_dir": str(self.ts_dir)}}
        if method == "DELETE":
            if self.delete_raises:
                raise RuntimeError("api down")
            return {"deleted": True}
        raise AssertionError("unexpected request: %s %s" % (method, url))


def test_k8s_lab_deletes_instance_after_success(monkeypatch, tmp_path):
    """成功跑完即删实例（e2e 卡片不再堆积在 WebUI 实例列表）。"""
    mod = _conftest_pkg()
    lab = _FakeLab(monkeypatch, mod, "done", tmp_path)
    art = mod._run_k8s_lab({"id": "cell-x", "config": "configs/x.json"})
    assert art.meta["run_id"] == "r-test"
    assert ("DELETE",
            "http://127.0.0.1:8500/api/instances/i-test") in lab.calls


def test_k8s_lab_keeps_instance_when_run_fails(monkeypatch, tmp_path):
    """失败保留实例快照（keep-debug）：不进入删除分支。"""
    mod = _conftest_pkg()
    lab = _FakeLab(monkeypatch, mod, "failed", tmp_path)
    with pytest.raises(AssertionError):
        mod._run_k8s_lab({"id": "cell-x", "config": "configs/x.json"})
    assert not [c for c in lab.calls if c[0] == "DELETE"]


def test_k8s_lab_instance_delete_failure_does_not_mask_result(
        monkeypatch, tmp_path):
    """删除失败 best-effort：成功的 run 仍然返回产物。"""
    mod = _conftest_pkg()
    _FakeLab(monkeypatch, mod, "done", tmp_path, delete_raises=True)
    art = mod._run_k8s_lab({"id": "cell-x", "config": "configs/x.json"})
    assert art.meta["run_id"] == "r-test"
