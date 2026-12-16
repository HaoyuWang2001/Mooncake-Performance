"""mc-config：workspace / CodeHub 配置仓本地生命周期（init/sync/push/whoami）。

覆盖 E-512：
- init 无远端即可用（本地 git init + 骨架 + 首次提交），URL 由 --remote 注入；
- 骨架完整（部署三件套 + env.mooncake.sh + 四个场景目录），幂等不覆盖已有文件；
- 工号绑定排他（换工号必须显式删除 .user）；
- push 只允许 users/<工号>/，越界/落后/脏工作区均显式拒绝；
- sync 走 pull --ff-only，脏工作区硬报错；
- whoami 输出工号 / origin / ahead-behind。
"""
import json
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from moonperf import workspace as W
from moonperf.core import paths


@pytest.fixture(autouse=True)
def workspace(monkeypatch, tmp_path):
    monkeypatch.delenv("MC_USER", raising=False)
    ws = os.path.join(str(tmp_path), "workspace")
    monkeypatch.setattr(paths, "WORKSPACE_DIR", ws)
    for key in ("GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME"):
        monkeypatch.setenv(key, "mc-test")
    for key in ("GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL"):
        monkeypatch.setenv(key, "mc-test@example.com")
    return ws


def _bare(tmp_path, name="remote.git"):
    path = os.path.join(str(tmp_path), name)
    subprocess.run(["git", "init", "--bare", "-b", "main", path],
                   check=True, capture_output=True)
    return path


def _switch(monkeypatch, tmp_path, name):
    ws = os.path.join(str(tmp_path), name)
    monkeypatch.setattr(paths, "WORKSPACE_DIR", ws)
    return ws


def _run(*argv):
    assert W.main(list(argv)) == 0


def _home(ws, ident):
    return os.path.join(ws, "hub", "users", ident)


def test_init_offline_creates_repo_and_skeleton(workspace):
    _run("init", "--user", "u1")
    assert open(os.path.join(workspace, ".user"), encoding="utf-8").read() \
        .strip() == "u1"
    hub = os.path.join(workspace, "hub")
    assert os.path.isdir(os.path.join(hub, ".git"))
    home = _home(workspace, "u1")
    for channel in ("_ssh", "_k8s"):
        for name in ("cluster", "global", "profile"):
            assert os.path.isfile(os.path.join(home, channel,
                                               name + ".json"))
    assert os.path.isfile(os.path.join(home, "env.mooncake.sh"))
    for engine, scenario in W.SCENARIO_DIRS:
        assert os.path.isdir(os.path.join(home, engine, scenario))
    # 本地仓库没有远端也能提交
    log = subprocess.run(["git", "-C", hub, "log", "--oneline"],
                         capture_output=True, text=True).stdout
    assert "mc-config init: users/u1" in log


def test_init_is_idempotent_and_keeps_user_edits(workspace):
    _run("init", "--user", "u1")
    cluster = os.path.join(_home(workspace, "u1"), "_ssh", "cluster.json")
    with open(cluster, "w", encoding="utf-8") as f:
        json.dump({"nodes": ["mine"]}, f)
    before = subprocess.run(
        ["git", "-C", os.path.join(workspace, "hub"), "rev-parse", "HEAD"],
        capture_output=True, text=True).stdout
    _run("init", "--user", "u1")
    assert json.load(open(cluster, encoding="utf-8")) == {"nodes": ["mine"]}
    after = subprocess.run(
        ["git", "-C", os.path.join(workspace, "hub"), "rev-parse", "HEAD"],
        capture_output=True, text=True).stdout
    assert before == after          # 无新增文件 -> 不产生空提交


def test_init_refuses_rebinding(workspace):
    _run("init", "--user", "u1")
    assert W.main(["init", "--user", "u2"]) == 2
    assert open(os.path.join(workspace, ".user"), encoding="utf-8").read() \
        .strip() == "u1"


def test_init_rejects_invalid_user(workspace):
    assert W.main(["init", "--user", "../evil"]) == 2
    assert not os.path.exists(os.path.join(workspace, ".user"))


def test_init_with_remote_pushes_skeleton(workspace, tmp_path):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    files = subprocess.run(
        ["git", "-C", remote, "ls-tree", "-r", "--name-only", "main"],
        capture_output=True, text=True).stdout.splitlines()
    assert "users/u1/_ssh/cluster.json" in files
    assert "users/u1/env.mooncake.sh" in files


def test_sync_pulls_other_users_and_own_updates(workspace, tmp_path,
                                                monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)

    other = _switch(monkeypatch, tmp_path, "workspace-u2")
    _run("init", "--user", "u2", "--remote", remote)
    extra = os.path.join(_home(other, "u2"), "python", "basic", "x.json")
    with open(extra, "w", encoding="utf-8") as f:
        json.dump({"engine": "python", "scenario": "basic"}, f)
    _run("push", "-m", "u2 scenario")

    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    _run("sync")
    assert os.path.isfile(os.path.join(workspace, "hub", "users", "u2",
                                       "python", "basic", "x.json"))


def test_sync_refuses_dirty_workspace(workspace, tmp_path):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    with open(os.path.join(_home(workspace, "u1"), "_ssh", "cluster.json"),
              "w", encoding="utf-8") as f:
        json.dump({"dirty": True}, f)
    assert W.main(["sync"]) == 2


def test_push_rejects_paths_outside_user_namespace(workspace, tmp_path):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    with open(os.path.join(workspace, "hub", "README.md"), "w",
              encoding="utf-8") as f:
        f.write("not mine\n")
    assert W.main(["push"]) == 2


def test_push_refuses_when_behind(workspace, tmp_path, monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)

    other = _switch(monkeypatch, tmp_path, "workspace-u2")
    _run("init", "--user", "u2", "--remote", remote)

    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    with open(os.path.join(_home(workspace, "u1"), "_ssh", "cluster.json"),
              "w", encoding="utf-8") as f:
        json.dump({"change": 1}, f)
    assert W.main(["push"]) == 2      # 未 sync，落后 origin


def test_push_without_changes_is_noop(workspace, tmp_path):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    _run("push")                      # 无改动：直接 0


def test_whoami_reports_binding_and_state(workspace, tmp_path, capsys):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    _run("whoami")
    out = capsys.readouterr().out
    assert "工号: u1" in out
    assert "origin: {}".format(remote) in out
    assert "ahead/behind: 0/0" in out


def test_git_subprocess_decodes_as_utf8(workspace, monkeypatch):
    """Windows 区域编码（GBK）不能参与解码：git 输出一律按 UTF-8。"""
    captured = {}
    real_run = subprocess.run

    def fake_run(cmd, **kwargs):
        captured.update(kwargs)
        return real_run(cmd, **kwargs)

    monkeypatch.setattr(W.subprocess, "run", fake_run)
    _run("init", "--user", "u1")
    assert captured.get("encoding") == "utf-8"
    assert captured.get("errors") == "replace"


def test_push_accepts_unicode_commit_message(workspace, tmp_path):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    extra = os.path.join(_home(workspace, "u1"), "python", "basic", "x.json")
    with open(extra, "w", encoding="utf-8") as f:
        json.dump({"engine": "python", "scenario": "basic"}, f)
    _run("push", "-m", "初始化集群配置：中文备注")
    hub = os.path.join(workspace, "hub")
    log = subprocess.run(["git", "-C", hub, "log", "-1", "--format=%s"],
                         capture_output=True, text=True,
                         encoding="utf-8").stdout
    assert log.strip() == "初始化集群配置：中文备注"
