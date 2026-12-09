"""B · 停机生命周期：信号注册、停止状态、运行级清理操作（B 的职责）。

运行级清理的机械实现（拆 ns/工作区、杀台账进程、删整目录）归 C 的
run 级面，待运行层设计落定后回填；本文件保留策略与等待循环。
"""
import atexit
import signal
import time

from utils import log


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
    if ctx is None:
        return
    if ctx.get("k8s_keep_debug"):
        # 供排障保留：STOP 显式拆除；否则下次运行 cleanup_leftovers 回收
        return
    try:
        cleanup_on_exit(ctx)
    except Exception:
        pass


def hold_for_debug(ctx):
    """keep-debug：阻塞等待 STOP/Ctrl+C（每 300s 一行提示）后抛 StopRequested；
    收场（cleanup_on_stop）交给停机路径。崩溃退出时刻意不拆（下次运行回收）。"""
    log("[k8s][DEBUG] holding run for troubleshooting; "
        "press STOP (WebUI) or Ctrl+C to tear down")
    last = time.time()
    while not stop_requested():
        time.sleep(1.0)
        if time.time() - last >= 300:
            last = time.time()
            log("[k8s][DEBUG] still holding (STOP to tear down)")
    raise StopRequested("stop requested")


def cleanup_on_exit(ctx):
    """正常结束：拆除部署环境（k8s 删命名空间与工作区；ssh 无）。"""
    from moonperf.execution import deploy_for
    deploy_for(ctx["deploy"]).cleanup_on_exit(ctx)


def cleanup_on_stop(ctx):
    """被停止：杀本次启动的远端进程、删 k8s 命名空间。"""
    from moonperf.execution import deploy_for
    deploy_for(ctx["deploy"]).cleanup_on_stop(ctx)


def cleanup_cluster(ctx):
    """--clean-up：删除集群每个节点上的整个测试目录。"""
    from moonperf.execution import deploy_for
    deploy_for(ctx["deploy"]).cleanup_cluster(ctx)


def reap_leftovers(ctx):
    """杀 .state 台账里记录的残留进程（含 k8s 残留命名空间回收）。"""
    from moonperf.execution import deploy_for
    deploy_for(ctx["deploy"]).cleanup_leftovers(ctx)
