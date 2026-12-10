"""B · 停机生命周期：信号注册、停止状态、运行级清理操作（B 的职责）。

停止状态的单一来源是 ``utils``：内存事件（信号 / WebUI STOP 触发）或
stop 文件（WebUI 写入）。本模块只做信号接线、检查点与运行级清理的策略，
机械实现（拆 ns/工作区、杀台账进程、删整目录）归 C 的 run 级面。
"""
import atexit
import os
import signal
import time

import utils
from utils import log


class StopRequested(RuntimeError):
    """请求停止（Ctrl+C / SIGTERM / WebUI STOP）。"""


_CLEANUP_CTX = None
_ATEXIT_REGISTERED = False
_STOP_SIGNALS = 0


def register_signal_handlers():
    """注册 SIGINT / SIGTERM / SIGBREAK：第一次请求停止，第二次强退。"""

    def _handler(signum, frame):
        global _STOP_SIGNALS
        _STOP_SIGNALS += 1
        if _STOP_SIGNALS >= 2:
            log("[STOP] second signal -> force exit (cleanup skipped)")
            os._exit(130)
        log("[STOP] signal {}: entering cleanup "
            "(press again to force)".format(signum))
        request_stop()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        try:
            signal.signal(sig, _handler)
        except (OSError, ValueError):
            pass


def setup_stop(flags):
    """开跑前停止设施：stop 文件（WebUI STOP）与 verbose 开关。"""
    flags = flags or {}
    path = flags.get("stop_file") or os.environ.get("BENCH_STOP_FILE")
    if path:
        utils.set_stop_file(path)
    utils.set_verbose(
        bool(flags.get("verbose"))
        or os.environ.get("MC_BENCH_VERBOSE", "") == "1")


def request_stop():
    utils.request_stop()


def stop_requested():
    return utils.stop_requested()


def check_stop():
    if utils.stop_requested():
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


def _during_cleanup(fn):
    """收尾期间关闭停止门：远端 teardown 命令必须跑完（stop 文件已存在）。"""
    from utils import set_cleanup_mode
    set_cleanup_mode(True)
    try:
        fn()
    finally:
        set_cleanup_mode(False)


def cleanup_on_exit(ctx):
    """正常结束：拆除部署环境（k8s 删命名空间与工作区；ssh 无）。"""
    from moonperf.execution import deploy_for
    _during_cleanup(lambda: deploy_for(ctx["deploy"]).cleanup_on_exit(ctx))


def cleanup_on_stop(ctx):
    """被停止：杀本次启动的远端进程、删 k8s 命名空间。"""
    from moonperf.execution import deploy_for
    _during_cleanup(lambda: deploy_for(ctx["deploy"]).cleanup_on_stop(ctx))


def cleanup_cluster(ctx):
    """--clean-up：删除集群每个节点上的整个测试目录。"""
    from moonperf.execution import deploy_for
    _during_cleanup(lambda: deploy_for(ctx["deploy"]).cleanup_cluster(ctx))


def reap_leftovers(ctx):
    """杀 .state 台账里记录的残留进程（含 k8s 残留命名空间回收）。"""
    from moonperf.execution import deploy_for
    _during_cleanup(lambda: deploy_for(ctx["deploy"]).cleanup_leftovers(ctx))
