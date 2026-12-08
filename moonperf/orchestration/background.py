"""B · 后台任务：单个串行工作线程，让后处理与画图并行于收尾。

B 自身不受函数式约束；这里只提供编排所需的最小机制。
"""
import queue
import threading


class _Job:
    def __init__(self, name, fn, args):
        self.name, self.fn, self.args = name, fn, args


_Q = queue.Queue()
_RESULTS = []
_LOCK = threading.Lock()
_WORKER = None


def _loop():
    while True:
        job = _Q.get()
        if job is None:
            _Q.task_done()
            return
        try:
            item = (job.name, True, job.fn(*job.args), None)
        except Exception as exc:  # noqa: BLE001  后台失败只记账
            item = (job.name, False, None, exc)
        with _LOCK:
            _RESULTS.append(item)
        _Q.task_done()


def _ensure_worker():
    global _WORKER
    if _WORKER is not None and _WORKER.is_alive():
        return
    _WORKER = threading.Thread(target=_loop, daemon=True)
    _WORKER.start()


def submit(name, fn, *args):
    """提交一个后台任务（串行执行）。"""
    _ensure_worker()
    _Q.put(_Job(name, fn, args))


def join():
    """等待全部任务完成；返回 [(name, ok, result, err), ...]。"""
    _Q.join()
    with _LOCK:
        results = list(_RESULTS)
        _RESULTS.clear()
    return results
