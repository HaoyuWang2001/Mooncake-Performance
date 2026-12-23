"""mc-config：workspace / CodeHub 配置仓本地生命周期（init/sync/push/whoami）。

覆盖 E-512：
- init 无远端即可用（本地 git init + 骨架 + 首次提交），URL 由 --remote 注入；
- 骨架完整（部署三件套 + env.mooncake.sh + 四个场景目录），幂等不覆盖已有文件；
- 工号绑定排他（换工号必须显式删除 .user）；
- push 只允许 users/<工号>/，越界已跟踪改动显式拒绝；
- sync 结构化同步：别人目录取远端版本（本地改动被覆盖），自己目录保留本地状态，
  远端与本地双向改自己目录显式拦截；
- push 落后/待推送历史越界时自动瘦身，工作区干净但 ahead>0 仍能推送；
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
    assert json.load(open(os.path.join(home, "python", "_configs.json"),
                          encoding="utf-8")) == {"engine": "python"}
    assert json.load(open(os.path.join(home, "python", "basic",
                                       "_configs.json"),
                          encoding="utf-8"))["scenario"] == "basic"
    assert os.path.isfile(os.path.join(home, "_k8s", "templates",
                                       "benchmark-pod.yaml.tpl"))
    for engine, scenario in W.SCENARIO_DIRS:
        assert os.path.isdir(os.path.join(home, engine, scenario))
    # 本地仓库没有远端也能提交
    log = subprocess.run(["git", "-C", hub, "log", "--oneline"],
                         capture_output=True, text=True).stdout
    assert "mc-config init: users/u1" in log


def test_init_scaffolds_own_inheritance_chain_and_templates(workspace):
    """workspace 运行期不再读 configs/：init 负责把继承碎片与 k8s 模板拷成
    用户自己的副本（configs/ 仅作示例/模板来源）。"""
    _run("init", "--user", "u1")
    home = _home(workspace, "u1")
    for rel in ("python/_configs.json", "python/basic/_configs.json",
                "python/pipeline/_configs.json", "kvtest/_configs.json",
                "kvtest/basic/_configs.json", "kvtest/pipeline/_configs.json",
                "_k8s/templates/benchmark-pod.yaml.tpl",
                "_k8s/templates/benchmark-deployment.yaml.tpl",
                "_k8s/templates/monitor-daemonset.yaml.tpl"):
        assert os.path.isfile(os.path.join(home, rel)), rel
    # 用户改过的碎片再跑 init 不被覆盖
    frag = os.path.join(home, "python", "basic", "_configs.json")
    with open(frag, "w", encoding="utf-8") as f:
        json.dump({"scenario": "basic", "duration": 7}, f)
    _run("init", "--user", "u1")
    assert json.load(open(frag, encoding="utf-8"))["duration"] == 7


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


def _git_commit_all(hub, message):
    subprocess.run(["git", "-C", hub, "add", "-A"], check=True,
                   capture_output=True)
    subprocess.run(["git", "-C", hub, "commit", "-m", message], check=True,
                   capture_output=True)


def _push_other(monkeypatch, tmp_path, remote, ident, rel, content,
                workspace_name=None):
    """另一个 workspace（另一个用户/同工号另一台机器）改文件并推送。"""
    other = _switch(monkeypatch, tmp_path, workspace_name or
                    "workspace-" + ident)
    if not os.path.isdir(os.path.join(other, "hub", ".git")):
        _run("init", "--user", ident, "--remote", remote)
    target = os.path.join(other, "hub", "users", ident, rel)
    os.makedirs(os.path.dirname(target), exist_ok=True)
    with open(target, "w", encoding="utf-8") as f:
        f.write(content)
    _run("push", "-m", "update " + rel)


def test_sync_keeps_dirty_own_dir_and_pulls_others(workspace, tmp_path,
                                                   monkeypatch, capsys):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    own = os.path.join(_home(workspace, "u1"), "_ssh", "cluster.json")
    with open(own, "w", encoding="utf-8") as f:
        json.dump({"dirty": True}, f)
    _push_other(monkeypatch, tmp_path, remote, "u2", "new.txt", "u2\n")
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    _run("sync")
    assert os.path.isfile(os.path.join(workspace, "hub", "users", "u2",
                                       "new.txt"))
    assert json.load(open(own, encoding="utf-8")) == {"dirty": True}
    assert "已保留本地 users/u1 改动" not in capsys.readouterr().out  # 未提交不进提交


def test_sync_overwrites_dirty_other_dir_with_remote(workspace, tmp_path,
                                                     monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    _push_other(monkeypatch, tmp_path, remote, "u2", "a.json", '{"v": 1}\n')
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    _run("sync")
    other_file = os.path.join(workspace, "hub", "users", "u2", "a.json")
    with open(other_file, "w", encoding="utf-8") as f:
        f.write('{"v": "local"}\n')                 # 本地改了别人目录
    _push_other(monkeypatch, tmp_path, remote, "u2", "a.json",
                '{"v": 2}\n', workspace_name="workspace-u2")
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    _run("sync")
    assert open(other_file, encoding="utf-8").read() == '{"v": 2}\n'


def test_sync_slims_committed_other_dir_changes(workspace, tmp_path,
                                                monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    _push_other(monkeypatch, tmp_path, remote, "u2", "a.json", '{"v": 1}\n')
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    _run("sync")
    hub = os.path.join(workspace, "hub")
    other_file = os.path.join(hub, "users", "u2", "a.json")
    with open(other_file, "w", encoding="utf-8") as f:
        f.write('{"v": "local-committed"}\n')
    _git_commit_all(hub, "manual commit outside own dir")
    _run("sync")
    assert open(other_file, encoding="utf-8").read() == '{"v": 1}\n'
    log = subprocess.run(["git", "-C", hub, "log", "--format=%s",
                          "origin/main..HEAD"], capture_output=True,
                         text=True, encoding="utf-8").stdout.strip()
    assert log == ""                             # 越界提交被远端历史取代


def test_sync_adopts_remote_own_when_local_unchanged(workspace, tmp_path,
                                                     monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    _push_other(monkeypatch, tmp_path, remote, "u1", "_ssh/cluster.json",
                '{"remote-machine": true}\n', workspace_name="workspace-u1-b")
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    _run("sync")
    own = os.path.join(_home(workspace, "u1"), "_ssh", "cluster.json")
    assert json.load(open(own, encoding="utf-8")) == {"remote-machine": True}


def test_sync_intercepts_bidirectional_own_dir_change(workspace, tmp_path,
                                                      monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    _push_other(monkeypatch, tmp_path, remote, "u1", "_ssh/cluster.json",
                '{"remote-machine": true}\n', workspace_name="workspace-u1-b")
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    own = os.path.join(_home(workspace, "u1"), "_ssh", "cluster.json")
    with open(own, "w", encoding="utf-8") as f:
        json.dump({"local": True}, f)
    assert W.main(["sync"]) == 2
    assert json.load(open(own, encoding="utf-8")) == {"local": True}
    hub = os.path.join(workspace, "hub")
    status = subprocess.run(["git", "-C", hub, "status", "--porcelain"],
                            capture_output=True, text=True).stdout
    assert "users/u1/_ssh/cluster.json" in status   # 工作区原样保留


def test_sync_intercepts_committed_local_vs_remote_own(workspace, tmp_path,
                                                       monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    hub = os.path.join(workspace, "hub")
    own = os.path.join(hub, "users", "u1", "_ssh", "cluster.json")
    with open(own, "w", encoding="utf-8") as f:
        json.dump({"local-committed": True}, f)
    _git_commit_all(hub, "local own commit")
    _push_other(monkeypatch, tmp_path, remote, "u1", "_ssh/cluster.json",
                '{"remote-machine": true}\n', workspace_name="workspace-u1-b")
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    assert W.main(["sync"]) == 2
    assert json.load(open(own, encoding="utf-8")) == {
        "local-committed": True}


def test_push_rejects_paths_outside_user_namespace(workspace, tmp_path,
                                                   monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    _push_other(monkeypatch, tmp_path, remote, "u2", "a.json", '{"v": 1}\n')
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    _run("sync")
    with open(os.path.join(workspace, "hub", "users", "u2", "a.json"),
              "w", encoding="utf-8") as f:
        f.write('{"tampered": true}\n')
    assert W.main(["push"]) == 2


def test_push_warns_untracked_outside_but_pushes_own(workspace, tmp_path,
                                                     capsys):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    with open(os.path.join(workspace, "hub", "README.md"), "w",
              encoding="utf-8") as f:
        f.write("scratch\n")
    own = os.path.join(_home(workspace, "u1"), "python", "basic", "x.json")
    with open(own, "w", encoding="utf-8") as f:
        json.dump({"engine": "python", "scenario": "basic"}, f)
    _run("push")
    assert "[WARN] 忽略自己目录之外的未跟踪文件" in capsys.readouterr().out
    files = subprocess.run(
        ["git", "-C", remote, "ls-tree", "-r", "--name-only", "main"],
        capture_output=True, text=True).stdout.splitlines()
    assert "users/u1/python/basic/x.json" in files
    assert "README.md" not in files


def test_push_behind_auto_slims_and_pushes(workspace, tmp_path, monkeypatch):
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)

    other = _switch(monkeypatch, tmp_path, "workspace-u2")
    _run("init", "--user", "u2", "--remote", remote)

    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    with open(os.path.join(_home(workspace, "u1"), "_ssh", "cluster.json"),
              "w", encoding="utf-8") as f:
        json.dump({"change": 1}, f)
    _run("push")                      # 落后时自动对齐远端再推
    files = subprocess.run(
        ["git", "-C", remote, "ls-tree", "-r", "--name-only", "main"],
        capture_output=True, text=True).stdout.splitlines()
    assert "users/u1/_ssh/cluster.json" in files
    assert "users/u2/_ssh/cluster.json" in files


def test_push_clean_tree_but_ahead_still_pushes(workspace, tmp_path):
    """工作区干净但本地领先（手动提交/merge）仍应推送，不得报无改动。"""
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    hub = os.path.join(workspace, "hub")
    own = os.path.join(_home(workspace, "u1"), "python", "basic", "y.json")
    with open(own, "w", encoding="utf-8") as f:
        json.dump({"engine": "python", "scenario": "basic"}, f)
    _git_commit_all(hub, "manual local commit")
    _run("push")
    files = subprocess.run(
        ["git", "-C", remote, "ls-tree", "-r", "--name-only", "main"],
        capture_output=True, text=True).stdout.splitlines()
    assert "users/u1/python/basic/y.json" in files


def test_push_after_manual_merge_slims_history_and_pushes(workspace, tmp_path,
                                                          monkeypatch):
    """复现用户故障：手动 merge 产生 merge commit 后再 push 应自动瘦身成功。"""
    remote = _bare(tmp_path)
    _run("init", "--user", "u1", "--remote", remote)
    hub = os.path.join(workspace, "hub")
    own = os.path.join(_home(workspace, "u1"), "python", "basic", "z.json")
    with open(own, "w", encoding="utf-8") as f:
        json.dump({"engine": "python", "scenario": "basic"}, f)
    _git_commit_all(hub, "local own commit")
    _push_other(monkeypatch, tmp_path, remote, "u2", "b.txt", "u2\n")
    monkeypatch.setattr(paths, "WORKSPACE_DIR", workspace)
    # 用户手动 pull（非快进）-> merge commit，工作区变干净
    subprocess.run(["git", "-C", hub, "pull", "--no-rebase", "--no-edit",
                    "origin", "main"], check=True, capture_output=True)
    status = subprocess.run(["git", "-C", hub, "status", "--porcelain"],
                            capture_output=True, text=True).stdout
    assert status.strip() == ""
    _run("push")
    files = subprocess.run(
        ["git", "-C", remote, "ls-tree", "-r", "--name-only", "main"],
        capture_output=True, text=True).stdout.splitlines()
    assert "users/u1/python/basic/z.json" in files
    assert "users/u2/b.txt" in files
    hooks = subprocess.run(
        ["git", "-C", remote, "rev-list", "--parents", "-1", "main"],
        capture_output=True, text=True).stdout.split()
    assert len(hooks) == 2            # 推送后远端为单父提交（无 merge commit）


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
