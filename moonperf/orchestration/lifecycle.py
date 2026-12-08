"""B · 停机生命周期：信号注册、停止状态、运行级清理操作（B 的职责）。

运行级清理的机械实现待在开跑前操作设计中确定（当前为空实现）。
"""
import atexit
import signal


class StopRequested(RuntimeError):
    """请求停止（Ctrl+C / SIGTERM / WebUI STOP）。"""


_STOPPED = False
_CLEANUP_CTX = None
_ATEXIT_REGISTERED = False


def register_signal_handlers():
    """注册 SIGINT / SIGTERM：收到信号后置停止标记。"""

    def _handler(signum, frame):
        request_stop()

    for name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, name, None)
        if sig is not None:
            signal.signal(sig, _handler)


def request_stop():
    global _STOPPED
    _STOPPED = True


def stop_requested():
    return _STOPPED


def check_stop():
    if _STOPPED:
        raise StopRequested("stop requested")


def register_cleanup(ctx):
    """注册 atexit 收场（闭包捕获 ctx）。"""
    global _CLEANUP_CTX, _ATEXIT_REGISTERED
    _CLEANUP_CTX = ctx
    if not _ATEXIT_REGISTERED:
        atexit.register(_atexit_cleanup)
        _ATEXIT_REGISTERED = True


def unregister_cleanup():
    global _CLEANUP_CTX
    _CLEANUP_CTX = None


def _atexit_cleanup():
    ctx = _CLEANUP_CTX
    if ctx is not None:
        try:
            cleanup_on_exit(ctx)
        except Exception:
            pass


def cleanup_on_exit(ctx):
    """正常结束：拆除部署环境。【待设计】"""
    ...


def cleanup_on_stop(ctx):
    """被停止：为已完成的 workload 出报表，并清理本次启动的残留。【待设计】"""
    ...


def cleanup_cluster(ctx):
    """--clean-up：删除集群每个节点上的整个测试目录。【待设计】"""
    ...
