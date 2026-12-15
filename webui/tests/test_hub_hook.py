"""CodeHub pre-receive 结构兜底：只写 users/<工号>/、JSON 合法、无符号链接/超大文件。

覆盖 E-513。服务端拿不到推送者身份，所以“只写自己”不在 hook 校验范围
（由 mc-config push 保证）；hook 只保证仓库结构不被破坏。
"""
import json
import os
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
HOOK = os.path.join(ROOT, "hub-template", "hooks", "pre-receive")

if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


def _git(cwd, *args):
    return subprocess.run(["git", "-C", cwd, *args],
                          capture_output=True, text=True)


def _setup(tmp_path):
    bare = os.path.join(str(tmp_path), "repo.git")
    subprocess.run(["git", "init", "--bare", "-b", "main", bare],
                   check=True, capture_output=True)
    hook = os.path.join(bare, "hooks", "pre-receive")
    shutil.copy2(HOOK, hook)
    os.chmod(hook, 0o755)
    work = os.path.join(str(tmp_path), "work")
    subprocess.run(["git", "init", "-b", "main", work],
                   check=True, capture_output=True)
    _git(work, "config", "user.name", "mc-test")
    _git(work, "config", "user.email", "mc-test@example.com")
    return bare, work


def _write(work, rel, content):
    path = os.path.join(work, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)
    return path


def _push(bare, work, message="t"):
    assert _git(work, "add", "-A").returncode == 0
    assert _git(work, "commit", "-m", message).returncode == 0
    return _git(work, "push", bare, "main")


def _good(work):
    _write(work, "users/u1/_ssh/cluster.json", json.dumps({"nodes": []}))
    _write(work, "users/u1/env.mooncake.sh", "export MC_X=1\n")
    _write(work, "users/u1/python/basic/x.json",
           json.dumps({"engine": "python", "scenario": "basic"}))


def test_hook_allows_user_namespace(tmp_path):
    bare, work = _setup(tmp_path)
    _good(work)
    proc = _push(bare, work)
    assert proc.returncode == 0, proc.stderr


def test_hook_allows_root_readme(tmp_path):
    bare, work = _setup(tmp_path)
    _write(work, "README.md", "# hub\n")
    proc = _push(bare, work)
    assert proc.returncode == 0, proc.stderr


def test_hook_rejects_paths_outside_user_namespace(tmp_path):
    bare, work = _setup(tmp_path)
    _write(work, "shared/x.json", "{}")
    proc = _push(bare, work)
    assert proc.returncode != 0
    assert "users/<工号>" in proc.stderr


def test_hook_rejects_unknown_user_entry(tmp_path):
    bare, work = _setup(tmp_path)
    _write(work, "users/u1/notes.txt", "hello\n")
    proc = _push(bare, work)
    assert proc.returncode != 0
    assert "notes.txt" in proc.stderr


def test_hook_rejects_bad_json(tmp_path):
    bare, work = _setup(tmp_path)
    _write(work, "users/u1/python/basic/x.json", "{not json")
    proc = _push(bare, work)
    assert proc.returncode != 0
    assert "JSON" in proc.stderr


def test_hook_rejects_oversized_file(tmp_path, monkeypatch):
    monkeypatch.setenv("MC_HUB_MAX_BYTES", "16")
    bare, work = _setup(tmp_path)
    _write(work, "users/u1/python/basic/x.json",
           json.dumps({"pad": "x" * 64}))
    proc = _push(bare, work)
    assert proc.returncode != 0
    assert "过大" in proc.stderr


def test_hook_rejects_symlink(tmp_path):
    bare, work = _setup(tmp_path)
    os.makedirs(os.path.join(work, "users", "u1", "python", "basic"))
    os.symlink("/etc/passwd",
               os.path.join(work, "users", "u1", "python", "basic", "x.json"))
    proc = _push(bare, work)
    assert proc.returncode != 0
    assert "符号链接" in proc.stderr


def test_hook_allows_deleting_own_file(tmp_path):
    bare, work = _setup(tmp_path)
    _good(work)
    assert _push(bare, work).returncode == 0
    _git(work, "rm", "users/u1/python/basic/x.json")
    proc = _push(bare, work, "remove")
    assert proc.returncode == 0, proc.stderr
