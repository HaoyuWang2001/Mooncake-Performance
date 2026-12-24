"""C 层 · 引擎轴：逻辑计划 → 物理进程拓扑、节点侧文件与控制协议。

计划坐标契约（场景产出、引擎消费；C3 生产）：
  plan["name"] / "runner" / "remote_log_dir" / "cfg" / "workers"
  plan["processes"]（realize 产物，每项）：
    {"kind": "batch", "clients", "threads", "size"}
    {"kind": "managed", "role", "node", "port", "log", "op",
     "client_id", "threads", "timeout", "kc_arg"}
  plan["instances"]（kvtest 单角色/多角色实例）：额外携带
    "cfg_file" / "payload"（base64 实例配置）
  plan["pids"]：managed 拉起后记录 [{"node", "pid", "label", "marker"}]
  plan["needs_prefill"]：reader 族操作需 prepare-store。

不出现场景名或部署实现的概念——通道一律经 deploy 参数获得。
"""
import posixpath
import time

from utils import log

from moonperf.engines.kvtest import plan as kvtest_plan
from moonperf.execution import rendezvous
from moonperf.execution.longrun import Heartbeat


def _q(value):
    """POSIX shell 单引号转义（远端命令用）。"""
    return "'" + str(value or "").replace("'", "'\"'\"'") + "'"


def _fanout_limit(n):
    """exec/http 扇出并行度：global.json parallel.fanout_workers（默认 16）。"""
    from utils import FANOUT_WORKERS
    return max(1, min(int(FANOUT_WORKERS or 1), max(1, int(n or 1))))


def _record_log(ctx, entry):
    """拉起时登记真实日志坐标（C 收尾 map/pull 的唯一来源）。"""
    if entry.get("log"):
        ctx.setdefault("_log_entries", []).append(entry)


class Engine:
    def realize(self, plan):
        """逻辑计划 → 物理计划：进程拓扑。"""
        ...

    def files(self, plan):
        """节点侧需要的文件清单：脚本 / 实例配置 / 引擎二进制。"""
        ...

    def prepare(self, ctx, plan, deploy):
        """工作单元绑定后的物理准备（实例载荷/启动前缀）；默认空操作。"""
        ...

    def log_plan(self, ctx, plan):
        """计划定稿后的参数摘要日志（引擎专属；默认无输出）。"""
        return None

    def collect_phase(self):
        """收集阶段分隔线名（引擎专属；默认无）。"""
        return None

    def gen_data(self, ctx, plan, deploy):
        """数据准备的存在性与机制；时机由场景决定。"""
        ...

    def launch(self, ctx, plan, deploy, *, role=None):
        """按控制协议拉起已 realize 的进程；role 限定角色（None=全部）。"""
        ...

    def start(self, ctx, plan, deploy):
        """起跑栅栏（受管协议；批处理形态为空操作）。"""
        ...

    def wait(self, ctx, plan, deploy):
        """测量窗口的统一等待：心跳 + 停止检查 + 期望时长。"""
        ...

    def stop(self, ctx, plan, deploy):
        """按控制协议停止：显式停止、关闭通知、或等待自退。"""
        ...


class Python(Engine):
    """python 客户端引擎：单角色 combo 为批处理命令；多角色为受管进程。"""

    needs_rendezvous = True

    def realize(self, plan):
        plan = dict(plan or {})
        cfg = plan.get("cfg") or {}
        if cfg.get("writer_and_reader_in_one_pod"):
            raise RuntimeError(
                "writer_and_reader_in_one_pod 仅支持 kvtest 引擎"
                "（python 引擎请移除该开关）")
        processes = []
        for c, t, ds in plan.get("runs") or []:
            processes.append({"kind": "batch", "clients": c,
                              "threads": t, "size": ds})
        for w in plan.get("writers") or []:
            processes.append(dict(w, kind="managed", role="writer"))
        for r in plan.get("readers") or []:
            processes.append(dict(r, kind="managed", role="reader"))
        plan["processes"] = processes
        return plan

    def files(self, plan):
        return ["run_benchmark_basic.sh", "run_benchmark_pipeline.sh",
                "mooncake_benchmark_client.py", "bench_etcd.py",
                "logstats.py", "quantiles.py", "tracestats.py"]

    # ---- 数据准备 ---------------------------------------------------------
    def gen_data(self, ctx, plan, deploy):
        """生成 value.bin，并按需预填充 store（时机由场景控制）。"""
        cfg = plan.get("cfg") or {}
        workers = plan.get("workers") or []
        if not workers:
            return
        runner = plan.get("runner") or ""
        log_dir = plan.get("remote_log_dir") or ""
        name = plan.get("name") or ""
        # 每个工作单元各有独立工作区（k8s pod emptyDir）：数据必须逐单元生成
        for size in plan.get("sizes") or []:
            log_path = "{}/{}.generate-data.log".format(log_dir, name)
            for worker in workers:
                deploy.exec(
                    ctx, worker,
                    "bash {} generate-data {} --data-size {}".format(
                        runner, log_path, size))
        if plan.get("needs_prefill"):
            self.prefill(ctx, plan, deploy, None)

    def prefill(self, ctx, plan, deploy, size):
        """get 族预填充：size 给定时按该 data_size 写（basic 多 size 矩阵
        逐 size 窗口前重新预填充，避免复用被最后一个 size 覆盖的 value.bin）。"""
        workers = plan.get("workers") or []
        if not workers:
            return
        runner = plan.get("runner") or ""
        log_dir = plan.get("remote_log_dir") or ""
        name = plan.get("name") or ""
        suffix = ".prepare-store.{}.log".format(size) if size \
            else ".prepare-store.log"
        log_path = "{}/{}{}".format(log_dir, name, suffix)
        extra = " --data-size {}".format(size) if size else ""
        for worker in workers:
            deploy.exec(ctx, worker,
                        "bash {} prepare-store {}{}".format(
                            runner, log_path, extra))

    # ---- 拉起 -------------------------------------------------------------
    def launch(self, ctx, plan, deploy, *, role=None):
        for proc in plan.get("processes") or []:
            if role is not None and proc.get("role") != role:
                continue
            if proc.get("kind") == "batch":
                self._launch_batch(ctx, plan, deploy, proc)
            else:
                self._launch_managed(ctx, plan, deploy, proc)

    def _launch_batch(self, ctx, plan, deploy, proc):
        cfg = plan.get("cfg") or {}
        runner = plan.get("runner") or ""
        log_dir = plan.get("remote_log_dir") or ""
        name = plan.get("name") or ""
        warmup = "false" if (ctx.get("flags") or {}).get("no_warmup") \
            else "true"
        log_path = "{}/{}.benchmark_c{}_t{}_{}.log".format(
            log_dir, name, proc["clients"], proc["threads"], proc["size"])
        command = ("bash {} benchmark {} --num-clients {} --num-threads {} "
                   "--warmup {} --data-size {}".format(
                       runner, log_path, proc["clients"], proc["threads"],
                       warmup, proc.get("size") or ""))
        qps = cfg.get("target_qps")
        if qps:
            try:
                per = float(qps) / max(1, int(proc["clients"]))
                command += " --target-qps {}".format(per)
            except (TypeError, ValueError):
                pass
        duration = float(cfg.get("duration") or 0)
        expected = duration + (5 if warmup == "true" else 0) + 10 \
            if duration > 0 else None
        workers = plan.get("workers") or []
        _record_log(ctx, {
            "worker": workers[0] if workers else None, "log": log_path,
            "role": plan.get("role") or None, "size": proc.get("size")})
        deploy.exec_long(
            ctx, workers[0], command,
            label="benchmark c{} t{} ({})".format(
                proc["clients"], proc["threads"], proc["size"]),
            expected_s=expected, pids_file=log_path + ".pids",
            cfg_name=name, marker=plan.get("pid_marker"),
            heartbeat=_heartbeat(ctx, plan, expected))

    def _launch_managed(self, ctx, plan, deploy, proc):
        runner = plan.get("runner") or ""
        log_path = proc.get("log") or ""
        nohup = log_path.replace(".log", ".nohup")
        warmup = "false" if (ctx.get("flags") or {}).get("no_warmup") \
            else "true"
        if proc.get("role") == "reader":
            command = ("nohup bash {} pipeline {} --client-id {} "
                       "--num-threads {} --role reader --listen-port {} "
                       "--warmup false --timeout {} --operation {} > {} "
                       "2>&1 & echo $!").format(
                           runner, log_path, proc.get("client_id"),
                           proc.get("threads") or 1, proc.get("port"),
                           proc.get("timeout") or 600,
                           proc.get("op") or "get", nohup)
        else:
            command = ("nohup bash {} pipeline {} --client-id {} "
                       "--role writer --listen-port {} --warmup {} "
                       "--operation {}{} > {} 2>&1 & echo $!").format(
                           runner, log_path, proc.get("client_id"),
                           proc.get("port"), warmup,
                           proc.get("op") or "put",
                           proc.get("kc_arg") or "", nohup)
        pid = str(deploy.exec(ctx, proc["node"], command) or "").strip()
        if pid:
            plan.setdefault("pids", []).append({
                "node": proc["node"], "pid": pid,
                "role": proc.get("role"),
                "label": "{} {}".format(proc.get("role"), proc.get("client_id")),
                "marker": plan.get("pid_marker")})
            _record_log(ctx, {"worker": proc.get("node"), "log": log_path,
                              "role": proc.get("role"),
                              "size": proc.get("size")})

    # ---- 栅栏 / 等待 / 停止 ----------------------------------------------
    def start(self, ctx, plan, deploy):
        rendezvous.parallel_start_barrier(ctx)
        writers = [p for p in plan.get("processes") or []
                   if p.get("role") == "writer"]
        for proc in writers:
            if not deploy.http(ctx, proc["node"], proc["port"], "/start"):
                raise RuntimeError(
                    "pipeline trigger failed for {} ({})".format(
                        proc.get("client_id"), proc["node"]))

    def wait(self, ctx, plan, deploy):
        """测量窗口 = 写侧进程自退（读侧等 /shutdown，不阻塞窗口）。"""
        for item in plan.get("pids") or []:
            if item.get("role") != "writer":
                continue
            _wait_pid(ctx, deploy, item, plan)

    def stop(self, ctx, plan, deploy):
        readers = [p for p in plan.get("processes") or []
                   if p.get("role") == "reader"]
        for proc in readers:
            deploy.http(ctx, proc["node"], proc["port"], "/shutdown")
        # shutdown 后等 reader 落盘退出（legacy 同款 60s 上限）
        for item in plan.get("pids") or []:
            if item.get("role") != "reader":
                continue
            _wait_pid(ctx, deploy, item, plan, timeout_s=60)


class Kvtest(Engine):
    """mooncake_kvtest 二进制引擎：受管形态（逐实例进程 + 控制协议）。

    实例间通过配置里的 nodes[] 直接建链（start_paused + /start），不参与
    orchestrator 侧的 etcd 会合。
    """

    needs_rendezvous = False

    def prepare(self, ctx, plan, deploy):
        from moonperf.engines.kvtest import instances
        from moonperf.execution import numa
        binder = numa.Binder(ctx, plan.get("cfg") or {},
                             ctx.get("globals") or {}, deploy)
        instances.prepare_instances(ctx, plan, binder)

    def log_plan(self, ctx, plan):
        from moonperf.engines.kvtest import instances
        instances.log_plan_summary(ctx, plan)

    def collect_phase(self):
        return "收集"

    def realize(self, plan):
        plan = dict(plan or {})
        cfg = plan.get("cfg") or {}
        role = plan.get("role")
        if role:
            base = plan.get("base") or plan
            result = kvtest_plan.single_role_plan(cfg, base, role)
        else:
            result = kvtest_plan.adapt_plan(
                cfg, plan, int(plan.get("node_count", 1)))
        merged = dict(plan)
        merged.update(result)
        merged["processes"] = [
            dict(w, kind="managed", role="writer")
            for w in merged.get("writers") or []
        ] + [
            dict(r, kind="managed", role="reader")
            for r in merged.get("readers") or []
        ]
        return merged

    def files(self, plan):
        cfg = (plan or {}).get("cfg") or {}
        files = ["run_kvtest.sh"]
        binary = str(((cfg.get("kvtest") or {}).get("binary_local"))
                     or "").strip()
        if binary:
            files.append(binary)
        return files

    def gen_data(self, ctx, plan, deploy):
        """pipeline：二进制自含数据（空操作）；basic reader：编排器 prefill。

        basic.cpp 的 get 族预热读取"编排器 prefill"写好的键：/start 前先用
        二进制的一次性 prefill 模式（前台）写满 key 区间。写侧（put 族）由
        被测进程自己建键，无需预填充。
        """
        if plan.get("role") != "reader":
            return None
        import base64
        import json as _json

        from moonperf.engines.kvtest import config as kvtest_config
        from moonperf.engines.kvtest import instances as kvtest_instances

        cfg = plan.get("cfg") or {}
        globals_cfg = ctx.get("globals") or {}
        cluster_session = ctx.get("cluster_session") or {}
        targets = kvtest_instances.store_targets(globals_cfg,
                                                 cluster_session)
        entries = _kvtest_entries(plan, None)
        if not entries:
            return None
        node = entries[0].get("node")
        scripts_dir = plan.get("remote_dir") or posixpath.dirname(
            plan.get("runner") or "")
        runner = posixpath.join(scripts_dir, "run_kvtest.sh")
        binary = plan.get("binary") or ""
        remote_log_dir = plan.get("remote_log_dir") or ""
        name = plan.get("name") or ""
        key_count = int(plan.get("key_count")
                        or cfg.get("key_count", 1000) or 1000)
        port = int((cfg.get("kvtest") or {}).get("local_port_base", 12345)
                   or 12345)
        for ds in [str(s) for s in (plan.get("sizes") or [])] or [""]:
            out_dir = "{}/{}.prefill.{}".format(remote_log_dir, name, ds)
            cfg_file = out_dir + ".json"
            log_file = out_dir + ".log"
            stage = kvtest_config.build_basic_stage_config(
                cfg, globals_cfg, ds, "prefill", key_count, out_dir, port,
                targets)
            if ctx.get("dry_run"):
                log("[dry-run] kvtest prefill {}: {} keys on {}".format(
                    ds, key_count, node))
                continue
            payload = base64.b64encode(
                _json.dumps(stage).encode("utf-8")).decode("ascii")
            deploy.exec(ctx, node,
                        "mkdir -p {d} && printf '%s' {p} | base64 -d > {f}"
                        .format(d=_q(out_dir), p=_q(payload),
                                f=_q(cfg_file)))
            log("[kvtest] prefill {}: {} keys on {}".format(
                ds, key_count, node))
            deploy.exec(ctx, node,
                        "bash {r} {l} {c} {b}".format(
                            r=_q(runner), l=_q(log_file), c=_q(cfg_file),
                            b=_q(binary)))
            rc = str(deploy.exec(
                ctx, node, "cat {}.exitrc 2>/dev/null".format(
                    _q(log_file))) or "").strip()
            if rc not in ("0", ""):
                tail = str(deploy.exec(
                    ctx, node, "tail -20 {} 2>/dev/null".format(
                        _q(log_file))) or "")
                raise RuntimeError(
                    "kvtest prefill {} failed (rc={}):\n{}".format(
                        ds, rc, tail))
        return None

    # ---- 拉起 -------------------------------------------------------------
    def launch(self, ctx, plan, deploy, *, role=None):
        # kvtest 有自己的启动脚本（场景 runner 是 python 客户端的脚本）
        scripts_dir = plan.get("remote_dir") or posixpath.dirname(
            plan.get("runner") or "")
        runner = posixpath.join(scripts_dir, "run_kvtest.sh")
        binary = plan.get("binary") or ""
        entries = _kvtest_entries(plan, role)
        for entry in entries:
            payload = entry.get("payload")
            if not payload or not entry.get("cfg_file"):
                raise RuntimeError(
                    "kvtest i{}: instance payload not prepared (engine.prepare "
                    "must run after worker binding)".format(entry.get("iid")))
        if not entries:
            return

        def _launch_one(entry):
            """单趟 exec：写 payload → nohup 拉起（后台）→ 回显 pid。"""
            inst_dir = entry.get("_inst_dir") or ""
            nohup = (entry.get("log") or "").replace(".log", ".nohup")
            command = (
                "mkdir -p {d} && printf '%s' {p} | base64 -d > {f} "
                "|| exit 1; "
                "{prefix}nohup bash {r} {log} {cfg} {bin} > {nohup} "
                "2>&1 & echo $!"
            ).format(
                d=_q(inst_dir), p=_q(entry.get("payload")),
                f=_q(entry.get("cfg_file")),
                prefix=entry.get("launch_prefix") or "",
                r=runner, log=entry.get("log") or "",
                cfg=entry.get("cfg_file") or "",
                bin=binary, nohup=nohup)
            return str(deploy.exec(ctx, entry["node"], command) or "").strip()

        workers = _fanout_limit(len(entries))
        if ctx.get("dry_run") or workers <= 1:
            pids = [_launch_one(e) for e in entries]
        else:
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=workers) as pool:
                pids = list(pool.map(_launch_one, entries))
        for entry, pid in zip(entries, pids):
            _record_log(ctx, {
                "kind": "kvtest", "worker": entry.get("node"),
                "log": entry.get("log"), "role": entry.get("role"),
                "size": entry.get("size"), "iid": entry.get("iid"),
                "unit": entry.get("unit"),
                "num_clients": entry.get("num_clients"),
                "num_threads": entry.get("num_threads"),
                "inst_dir": entry.get("_inst_dir"),
                "out_dir": entry.get("_out_dir"),
                "log_base": entry.get("_log_base")})
            if pid:
                plan.setdefault("pids", []).append({
                    "node": entry["node"], "pid": pid,
                    "role": entry.get("role"),
                    "label": "kvtest i{}".format(entry.get("iid")),
                    "marker": plan.get("pid_marker")})

    def start(self, ctx, plan, deploy):
        """健康门 → /start 栅栏（记录各 size 的测量起点，供 map 过滤）。"""
        entries = _kvtest_entries(plan, None)
        _health_gate(ctx, deploy, entries,
                     float(plan.get("health_timeout_s") or 120))
        rendezvous.parallel_start_barrier(ctx)
        epochs = ctx.setdefault("_kvtest_start_epochs", {})

        def _start_one(entry):
            # 并行调用下单个失败可能来自共享连接断开：重试一次（legacy
            # _pipeline_http_parallel 同款；deploy.http 失败时连接已 drop，
            # 重试走新连接）。
            for _attempt in (0, 1):
                if deploy.http(ctx, entry["node"], entry["port"], "/start"):
                    key = str(entry.get("unit") or entry.get("size") or "")
                    epochs[key] = time.time()
                    return True
            return False

        if entries:
            workers = _fanout_limit(len(entries))
            if ctx.get("dry_run") or workers <= 1:
                oks = [_start_one(e) for e in entries]
            else:
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    oks = list(pool.map(_start_one, entries))
            for entry, ok in zip(entries, oks):
                if not ok:
                    raise RuntimeError(
                        "kvtest /start failed for i{} ({})".format(
                            entry.get("iid"), entry["node"]))

    def wait(self, ctx, plan, deploy):
        """测量窗口 = warmup + duration（二进制由 /stop 显式结束）。"""
        cfg = plan.get("cfg") or {}
        warmup = float((cfg.get("warmup") or {}).get("duration") or 0)
        duration = float(cfg.get("duration") or 0)
        window = warmup + duration
        if window <= 0:
            return
        hb = _heartbeat(ctx, plan, window)
        log("[kvtest] measurement window: {:g}s".format(window))
        started = time.time()
        while time.time() - started < window:
            ctx["check_stop"]()
            if hb is not None:
                hb.tick()
            time.sleep(min(1.0, max(0.05, window - (time.time() - started))))

    def stop(self, ctx, plan, deploy):
        """- /stop 全体 → 等退出（进度与结束行对齐 legacy）。"""
        entries = _kvtest_entries(plan, None)
        log("[kvtest] /stop: 通知 {} 个实例停机并落盘...".format(len(entries)))
        if entries:
            if ctx.get("dry_run") or len(entries) == 1:
                for entry in entries:
                    deploy.http(ctx, entry["node"], entry["port"], "/stop")
            else:
                from concurrent.futures import ThreadPoolExecutor

                def _notify(entry):
                    deploy.http(ctx, entry["node"], entry["port"], "/stop")

                with ThreadPoolExecutor(
                        max_workers=_fanout_limit(len(entries))) as pool:
                    list(pool.map(_notify, entries))
        pids = list(plan.get("pids") or [])
        if not pids:
            return
        from concurrent.futures import ThreadPoolExecutor, as_completed
        t0 = time.time()
        last = t0
        done_count = 0
        exited = 0
        with ThreadPoolExecutor(
                max_workers=_fanout_limit(len(pids))) as pool:
            futs = {pool.submit(_wait_pid, ctx, deploy, item, plan): item
                    for item in pids}
            for fut in as_completed(futs):
                try:
                    ok = bool(fut.result())
                except Exception:                  # noqa: BLE001
                    ok = False
                if ok:
                    exited += 1
                done_count += 1
                now = time.time()
                if (done_count < len(pids) and now - last >= 10):
                    last = now
                    log("[kvtest] 实例正在退出: {}/{} ({:.0f}s)".format(
                        done_count, len(pids), now - t0))
        if not ctx.get("dry_run"):
            log("[kvtest] instances exited: {}/{} ({:.1f}s)".format(
                exited, len(pids), time.time() - t0))


# ---- 共享原语 --------------------------------------------------------------

def _heartbeat(ctx, plan, total_s):
    interval = int(((ctx.get("globals") or {})
                    .get("heartbeat_interval_s") or 0))
    if interval <= 0 or not total_s:
        return None
    return Heartbeat(plan.get("name") or "run", total_s, interval)


def _wait_pid(ctx, deploy, item, plan, timeout_s=None):
    """轮询远端进程退出（marker 防 pid 复用误判）。"""
    node = item["node"]
    pid = item["pid"]
    marker = item.get("marker")
    if marker:
        poll = ("kill -0 {pid} 2>/dev/null && "
                "tr '\\0' ' ' < /proc/{pid}/cmdline 2>/dev/null | "
                "grep -qF {m} && echo ALIVE || echo DEAD").format(
                    pid=pid, m=_marker_probe(marker))
    else:
        # 僵尸进程 kill -0 仍成功（容器内 PID 1 不回收），必须看 /proc 状态
        poll = ("kill -0 {pid} 2>/dev/null && "
                "[ \"$(awk '{{print $3}}' /proc/{pid}/stat 2>/dev/null)\""
                " != \"Z\" ] && echo ALIVE || echo DEAD").format(pid=pid)
    deadline = time.time() + float(
        timeout_s if timeout_s is not None
        else (plan.get("client_timeout_s") or 600))
    while time.time() < deadline:
        ctx["check_stop"]()
        alive = str(deploy.exec(ctx, node, poll) or "").strip()
        if alive != "ALIVE":
            return True
        time.sleep(1)
    log("[WARN] {} still running after timeout".format(item.get("label")))
    return False


def _marker_probe(marker):
    return marker[:len(marker) // 2] + '""' + marker[len(marker) // 2:]


def _kvtest_entries(plan, role):
    entries = plan.get("processes")
    if entries is None:
        entries = plan.get("instances")
    if entries is None:
        entries = list(plan.get("writers") or []) \
            + list(plan.get("readers") or [])
    if role is not None:
        entries = [e for e in entries if e.get("role") == role]
    return list(entries)


class InstanceGateError(RuntimeError):
    """健康门超时：保留仍未就绪的实例条目（``.failing``），供失败诊断
    按实例 pinpoint（pod 状态 / ssh IP + 原始日志目录）。消息文本与
    旧版一致，保持日志检索习惯。"""

    def __init__(self, message, failing):
        RuntimeError.__init__(self, message)
        self.failing = list(failing)


def _health_gate(ctx, deploy, entries, timeout_s):
    if not entries:
        return
    pending = list(entries)
    started = time.time()
    last_progress = started
    what = "instances"
    log("[kvtest] launched {} {}, waiting health gate (timeout {}s)".format(
        len(pending), what, int(timeout_s)))

    def _probe(entry):
        return deploy.http(ctx, entry["node"], entry["port"], "/health",
                           method="GET")

    while pending:
        ctx["check_stop"]()
        workers = _fanout_limit(len(pending))
        if ctx.get("dry_run") or workers <= 1:
            results = [_probe(e) for e in pending]
        else:
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=workers) as pool:
                results = list(pool.map(_probe, pending))
        pending = [e for e, ok in zip(pending, results) if not ok]
        if not pending:
            log("[kvtest] health gate: {}/{} {} healthy ({:.1f}s)".format(
                len(entries), len(entries), what, time.time() - started))
            return
        now = time.time()
        if now - started > timeout_s:
            raise InstanceGateError(
                "kvtest health gate timed out after {}s: {}/{} not healthy: "
                "{}".format(int(timeout_s), len(pending), len(entries),
                            ", ".join("i{} on {}".format(e.get("iid"),
                                                         e["node"])
                                      for e in pending[:8])), pending)
        if now - last_progress >= 10:
            last_progress = now
            log("[kvtest] 实例正在就绪: {}/{} ({:.0f}s)".format(
                len(entries) - len(pending), len(entries), now - started))
        time.sleep(2)
