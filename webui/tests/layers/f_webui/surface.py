"""F 层（WebUI）接口适配：后端 server 工厂。

今日指向 ``webui/backend/main.py``；物理重构时只改本文件的 import。
"""
import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from webui.backend.main import create_server  # noqa: E402
