"""A 层测试夹具入口。"""
import pytest

from . import fixtures


@pytest.fixture
def tree(tmp_path):
    return fixtures.make_tree(tmp_path)


@pytest.fixture
def inherit(tree, monkeypatch):
    """合成树 + 继承根 env（A 层除 argv 外唯一的环境输入）。"""
    monkeypatch.setenv("MC_CONFIGS_INHERIT_ROOT", tree["root"])
    return tree
