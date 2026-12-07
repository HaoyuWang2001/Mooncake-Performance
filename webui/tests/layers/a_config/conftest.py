"""A 层测试夹具入口。"""
import pytest

from . import fixtures


@pytest.fixture
def tree(tmp_path):
    return fixtures.make_tree(tmp_path)
