"""C 层 · 长阻塞命令执行：进度行 + 心跳 + 停止 + pids 台账。

基于 utils 的传输原语实现（ssh 通道轮询 / kubectl 子进程线程），不依赖
legacy 编排器。停止语义走 ctx["check_stop"]。
"""
import threading
import time

from utils import (_drain_chan, _ssh_client, _ssh_drop, controller_stream,
                   get_node, is_k8s_node, kubectl_exec_line, log, log_detail,
                   ssh_check_output)

from moonperf.deployments.state import state_append

_DEFAULT_MARKER = "mooncake_benchmark_client"


class Heartbeat:
    """长等待的周期进度行（每个等待循环独占一个实例）。"""

    def __init__(self, tag, total_s=None, interval_s=60):
        self.tag = tag
        self.total_s = float(total_s) if total_s else None
        self.interval_s = int(interval_s or 0)
        self.t0 = time.time()
        self.last = self.t0

    def tick(self):
        if self.interval_s <= 0:
            return
        now = time.time()
        if now - self.last < self.interval_s:
            return
        self.last = now
        elapsed = now - self.t0
        if self.total_s:
            remain = max(0.0, self.total_s - elapsed)
            log("[{}] 测试已进行 {}，剩余 {}，预计结束于 {}".format(
                self.tag, _fmt_hms(elapsed), _fmt_hms(remain),
                time.strftime("%H:%M:%S", time.localtime(now + remain))))
        else:
            log("[{}] 测试已进行 {}".format(self.tag, _fmt_hms(elapsed)))


def _fmt_hms(seconds):
    seconds = int(max(0, round(seconds)))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return "{}h{}m{}s".format(h, m, s)


def _wait_suffix(t0, expected_s):
    if not expected_s:
        return ""
    end = time.strftime("%H:%M:%S",
                        time.localtime(t0 + float(expected_s)))
    return " (Expected: {}s, ETA {})".format(int(expected_s), end)


def run_long(ctx, worker, command, label, *, expected_s=None, pids_file=None,
             cfg_name=None, marker=None, heartbeat=None):
    """执行一条阻塞到结束的长命令；rc != 0 抛 RuntimeError。

    停止：轮询 ctx["check_stop"]，触发时关闭通道 / 标记 kubectl 子进程退出，
    收尾后原样抛出停止异常。
    """
    cluster = ctx["cluster"]
    node = get_node(cluster, worker)
    dry = ctx.get("dry_run", False)
    if is_k8s_node(node):
        log_detail("[k8s] $ {}".format(kubectl_exec_line(node, command)))
    else:
        log_detail("[ssh] {} : {}".format(node.get("ip"), command))
    if dry:
        log_detail("      (dry-run, skipped)")
        return
    t0 = time.time()
    recorded = False

    def _check_stop():
        ctx["check_stop"]()

    def _record():
        nonlocal recorded
        if recorded or not pids_file:
            return
        if _record_pids(node, pids_file, label, cfg_name, marker):
            recorded = True

    if is_k8s_node(node):
        holder = {"rc": 1, "stopped": False}

        def _run():
            try:
                holder["rc"] = controller_stream(
                    node["_controller"],
                    ["-n", node["_ns"], "exec", node["_pod"],
                     "--", "bash", "-c", command])
            except Exception as exc:               # noqa: BLE001
                log("[exec] {} failed: {}".format(node["_pod"], exc))
                holder["rc"] = 1

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        log("{} running...{}".format(label, _wait_suffix(t0, expected_s)))
        while th.is_alive():
            _check_stop()
            _record()
            if heartbeat is not None:
                heartbeat.tick()
            time.sleep(1)
        th.join()
        rc = holder["rc"]
    else:
        client = _ssh_client(node)
        _stdin, stdout, _stderr = client.exec_command(command)
        chan = stdout.channel
        log("{} running...{}".format(label, _wait_suffix(t0, expected_s)))
        while not chan.exit_status_ready():
            try:
                _check_stop()
            except Exception:
                try:
                    chan.close()
                except Exception:                  # noqa: BLE001
                    pass
                _ssh_drop(node)
                raise
            _drain_chan(chan, True, [])
            _record()
            if heartbeat is not None:
                heartbeat.tick()
            time.sleep(1)
        grace = time.time() + 5
        while (chan.recv_ready() or chan.recv_stderr_ready()
                or not chan.eof_received) and time.time() < grace:
            _drain_chan(chan, True, [])
            time.sleep(0.05)
        _drain_chan(chan, True, [])
        rc = chan.recv_exit_status()
    log("{} done rc={} elapsed={:.1f}s".format(label, rc, time.time() - t0))
    if rc != 0:
        raise RuntimeError("command failed (rc={}) on {}: {}".format(
            rc, worker, command))


def _record_pids(node, pids_file, label, cfg_name, marker):
    """读一次远端 pids 文件并把 pids 记入 .state 台账；读到才返回 True。"""
    try:
        raw = ssh_check_output(
            node["ip"], node,
            "cat {f} 2>/dev/null || true".format(f=pids_file), quiet=True)
    except Exception:                              # noqa: BLE001
        raw = ""
    pids = [x for x in raw.split() if x.strip().isdigit()]
    if not pids:
        return False
    state_append([{
        "ip": node["ip"], "node": node.get("_pod") or "", "port": None,
        "fabric_host": None, "pid": p,
        "label": "{} client".format(label), "cfg": cfg_name,
        "marker": marker or _DEFAULT_MARKER,
        "ts": time.strftime("%Y-%m-%d %H:%M:%S")} for p in pids])
    return True
