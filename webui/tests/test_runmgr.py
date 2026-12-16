#!/usr/bin/env python3
"""runmgr 逻辑测试：多实例并发 / 共享资源守卫 / 停止 / scheduler 等待语义。

不依赖 mock 集群：benchmark 槽用 sleep 假进程模拟。
"""
import json
import os
import subprocess
import sys
import tempfile
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from webui.backend import conflicts, runmgr


@pytest.fixture(autouse=True)
def _isolated_runs_dir(tmp_path, monkeypatch):
    """恢复逻辑会扫描 RUNS_DIR 里的 running 记录：每个用例用独立目录，
    避免测试之间互相接管残留进程。"""
    d = tmp_path / "runs"
    d.mkdir()
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    yield d


def _sleep_argv(sec=30):
    return [sys.executable, "-c", "import time; time.sleep({})".format(sec)]


def _ident(kind="k8s", value="c1||ns1"):
    return [{kind: value}]


def _wait_status(run, want, tries=60):
    for _ in range(tries):
        if run.status == want:
            return
        time.sleep(0.2)
    raise AssertionError("status {} != {}".format(run.status, want))


def test_concurrent_runs_with_disjoint_identities():
    mgr = runmgr.RunManager()
    a = mgr.start_benchmark(_sleep_argv(), identities=_ident(value="c1||ns1"))
    b = mgr.start_benchmark(_sleep_argv(), identities=_ident(value="c1||ns2"))
    try:
        assert set(mgr.active) == {a.id, b.id}
        status = mgr.status()
        assert status["active_run"] is not None
        assert len(status["active_runs"]) == 2
        assert a.state_path and a.state_path.endswith(".state")
    finally:
        mgr.stop_run(a.id)
        mgr.stop_run(b.id)
        _wait_status(a, "stopped")
        _wait_status(b, "stopped")
    assert mgr.active == {}


def test_conflict_refuses_same_resource():
    mgr = runmgr.RunManager()
    a = mgr.start_benchmark(_sleep_argv(), identities=_ident(value="c1||ns1"))
    try:
        try:
            mgr.start_benchmark(_sleep_argv(), identities=_ident(value="c1||ns1"))
            raise AssertionError("shared k8s identity must be rejected")
        except runmgr.SlotBusy as exc:
            assert "shared resource" in exc.reason and a.id in exc.reason
    finally:
        mgr.stop_run(a.id)
        _wait_status(a, "stopped")


def test_same_instance_refused_while_running():
    mgr = runmgr.RunManager()
    a = mgr.start_benchmark(_sleep_argv(),
                            meta={"instance": "i1", "instance_name": "A"},
                            identities=_ident(value="c1||ns1"))
    try:
        try:
            mgr.start_benchmark(_sleep_argv(),
                                meta={"instance": "i1"},
                                identities=_ident(value="c9||ns9"))
            raise AssertionError("same instance must not run twice")
        except runmgr.SlotBusy as exc:
            assert "already has an active run" in exc.reason
    finally:
        mgr.stop_run(a.id)
        _wait_status(a, "stopped")


def test_stop_and_slot_release():
    mgr = runmgr.RunManager()
    run = mgr.start_benchmark(_sleep_argv(), identities=_ident())
    assert run.status == "running"
    mgr.stop_run(run.id)
    _wait_status(run, "stopped")
    # after stop the identity is free again
    run2 = mgr.start_benchmark(_sleep_argv(1), identities=_ident())
    mgr.stop_run(run2.id)
    time.sleep(1.5)


def test_scheduler_runs_task_and_waits_for_active_runs():
    mgr = runmgr.RunManager()
    with tempfile.TemporaryDirectory() as td:
        out = os.path.join(td, "task.out")
        soon = time.strftime("%Y-%m-%d") + " " + time.strftime(
            "%H:%M:%S", time.localtime(time.time() + 3))
        plan_path = os.path.join(td, "plan.json")
        with open(plan_path, "w", encoding="utf-8") as f:
            json.dump({"wait_seconds": 1, "on_fail": "continue",
                       "tasks": [{"date": soon.split()[0],
                                  "time": soon.split()[1],
                                  "command": "echo scheduler-ok",
                                  "output": out}]}, f)
        blocker = mgr.start_benchmark(_sleep_argv(8), identities=_ident())
        sch = mgr.start_scheduler(plan_path)
        # trigger time reached but a benchmark is active -> waiting_slot
        time.sleep(4.5)
        assert sch.state in ("waiting_slot", "executing"), sch.state
        mgr.stop_run(blocker.id)
        _wait_status(blocker, "stopped")
        for _ in range(60):
            if sch.state == "done":
                break
            time.sleep(0.5)
        assert sch.state == "done", sch.state
        content = open(out, encoding="utf-8").read()
        assert "scheduler-ok" in content
        assert "[task 1]" in content


def test_scheduler_chained_task_after_explicit_trigger():
    """无 date/time 的接续任务：用 wait_seconds 排在上一个任务之后。

    回归：runmgr._scheduler_loop_inner 曾把 `datetime.timedelta` 当模块属性用
    （实际 `from datetime import datetime` 导入的是类）→ 第一个任务结束后
    AttributeError，整个 scheduler aborted，接续任务永远不跑。
    """
    mgr = runmgr.RunManager()
    with tempfile.TemporaryDirectory() as td:
        out = os.path.join(td, "chained.out")
        soon = time.strftime("%Y-%m-%d") + " " + time.strftime(
            "%H:%M:%S", time.localtime(time.time() + 2))
        plan_path = os.path.join(td, "plan.json")
        with open(plan_path, "w", encoding="utf-8") as f:
            json.dump({"wait_seconds": 1, "on_fail": "continue",
                       "tasks": [
                           {"date": soon.split()[0], "time": soon.split()[1],
                            "command": "echo explicit-ok",
                            "output": out},
                           {"command": "echo chained-ok", "output": out},
                       ]}, f)
        sch = mgr.start_scheduler(plan_path)
        deadline = time.time() + 30
        while time.time() < deadline and sch.state not in ("done", "aborted"):
            time.sleep(0.5)
        assert sch.state == "done", "{}: {}".format(sch.state, sch.events[-3:])
        content = open(out, encoding="utf-8").read()
        assert "explicit-ok" in content
        assert "[task 2]" in content
        assert "chained-ok" in content


def _orphan_json(d, rid, status="running", meta=None):
    with open(os.path.join(str(d), rid + ".json"), "w", encoding="utf-8") as f:
        json.dump({"id": rid, "kind": "benchmark", "cmd": "orphan",
                   "argv": [], "status": status, "rc": None,
                   "t0": time.time(), "meta": meta or {}}, f)


def test_restart_recovers_orphan_run_and_stop(tmp_path, monkeypatch):
    """webui 重启后：按 --stop-file 定位遗留进程并接管；stop 可正常触发。"""
    d = tmp_path / "runs"
    rid = "rORPHAN"
    stop = d / (rid + ".stop")
    _orphan_json(d, rid, meta={"instance": "i1", "request": {"flags": {}}})
    (d / (rid + ".log")).write_text("[benchmark] running\n", encoding="utf-8")
    # 模拟 runmgr 的拉起方式：独立会话（webui 重启后仍存活）
    proc = subprocess.Popen([sys.executable, "-c",
                             "import time; time.sleep(60)",
                             "--stop-file", str(stop)],
                            start_new_session=True)
    try:
        mgr = runmgr.RunManager()
        assert rid in mgr.active, "orphan benchmark must be re-adopted"
        assert mgr.active[rid].pid == proc.pid
        assert mgr.active[rid].stop_path == str(stop)
        run, err = mgr.stop_run(rid)
        assert err is None and run.stopping
        deadline = time.time() + 15
        while time.time() < deadline and rid in mgr.active:
            time.sleep(0.2)
        assert rid not in mgr.active, "adopted run must finish after stop"
        saved = json.load(open(d / (rid + ".json"), encoding="utf-8"))
        assert saved["status"] == "stopped"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_restart_marks_processless_running_terminal(tmp_path, monkeypatch):
    """running 记录无对应进程：按日志终态收敛（而不是永久卡运行中）。"""
    d = tmp_path / "runs"
    _orphan_json(d, "rDEAD1")
    (d / "rDEAD1.log").write_text("[benchmark] no summary here\n",
                                  encoding="utf-8")
    _orphan_json(d, "rDEAD2")
    (d / "rDEAD2.log").write_text(
        "[benchmark] SUMMARY: all 1 scenarios OK\n", encoding="utf-8")
    # 日志置为过期（新鲜日志会被「不误判」保护保持 running，见下一个用例）
    old = time.time() - 3600
    os.utime(str(d / "rDEAD1.log"), (old, old))
    os.utime(str(d / "rDEAD2.log"), (old, old))
    mgr = runmgr.RunManager()
    assert not mgr.active
    assert json.load(open(d / "rDEAD1.json"))["status"] == "aborted"
    assert json.load(open(d / "rDEAD1.json"))["end_reason"] == "lost_after_restart"
    assert json.load(open(d / "rDEAD2.json"))["status"] == "done"
    assert json.load(open(d / "rDEAD2.json"))["end_reason"] == "completed"


def test_restart_converges_stop_and_signal_reasons(tmp_path, monkeypatch):
    """重启收敛原因：停止中（保留操作人）→ stopped/user；[STOP] 痕迹 → stopped/signal。"""
    d = tmp_path / "runs"
    runtime = 3600
    old = time.time() - runtime
    # 停止流程已发起（落盘 stopping + 操作人）→ 已停止 · user · bob
    _orphan_json(d, "rUSER")
    with open(d / "rUSER.json", encoding="utf-8") as f:
        doc = json.load(f)
    doc.update({"stopping": True, "stopping_by": "bob",
                "stopping_at": old})
    json.dump(doc, open(d / "rUSER.json", "w", encoding="utf-8"))
    (d / "rUSER.log").write_text("[benchmark] ticking\n", encoding="utf-8")
    # 日志有 STOP 痕迹（信号/Ctrl+C）→ stopped · signal
    _orphan_json(d, "rSIG")
    (d / "rSIG.log").write_text(
        "[STOP] requested (StopRequested); collecting a partial report ...\n",
        encoding="utf-8")
    for n in ("rUSER.log", "rSIG.log"):
        os.utime(str(d / n), (old, old))
    mgr = runmgr.RunManager()
    assert not mgr.active
    u = json.load(open(d / "rUSER.json"))
    assert u["status"] == "stopped" and u["end_reason"] == "user"
    assert u["end_by"] == "bob" and u["end_at"]
    s = json.load(open(d / "rSIG.json"))
    assert s["status"] == "stopped" and s["end_reason"] == "signal"


def test_poll_finalize_reasons(tmp_path, monkeypatch):
    """正常退出 → done/completed；非零退出 → failed/failed；被信号杀 → aborted/signal。"""
    d = tmp_path / "runs"
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    mgr = runmgr.RunManager()
    runs = []
    for code in (0, 3):
        r = mgr.start_benchmark(
            [sys.executable, "-c", "import sys; sys.exit({})".format(code)],
            meta={"instance": "i{}".format(code)})
        runs.append(r)
    sig = mgr.start_benchmark(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        meta={"instance": "isig"})
    try:
        deadline = time.time() + 15
        while time.time() < deadline and len(mgr.active) > 1:
            time.sleep(0.2)
        assert len(mgr.active) == 1 and sig.id in mgr.active
        os.kill(sig.proc.pid, 9)
        deadline = time.time() + 15
        while time.time() < deadline and mgr.active:
            time.sleep(0.2)
        assert not mgr.active
        saved = {rid: json.load(open(d / (rid + ".json")))
                 for rid in (runs[0].id, runs[1].id, sig.id)}
        ok = saved[runs[0].id]
        assert ok["status"] == "done" and ok["end_reason"] == "completed"
        bad = saved[runs[1].id]
        assert bad["status"] == "failed" and bad["end_reason"] == "failed"
        killed = saved[sig.id]
        assert killed["status"] == "aborted"
        assert killed["end_reason"] == "signal" and killed["rc"] == -9
    finally:
        for r in runs + [sig]:
            if r.proc is not None and r.proc.poll() is None:
                r.proc.kill()
                r.proc.wait(timeout=5)


def test_stop_records_operator_and_end_reason(tmp_path, monkeypatch):
    """停止发起即落盘 stopping_by/at；poll 收敛为 stopped/user/操作人。"""
    d = tmp_path / "runs"
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    mgr = runmgr.RunManager()
    monkeypatch.setattr(runmgr, "_send_graceful_stop", lambda proc: None)
    monkeypatch.setattr(mgr, "_reap_remote_async", lambda run: None)

    class _Proc(object):
        pid = 424242
        done = False

        def poll(self):
            return 0 if self.done else None

    proc = _Proc()
    rid = "rSTOPBY"
    run = runmgr.Run(rid, "benchmark", "x", [], str(d / (rid + ".log")),
                     meta={"instance": "i1"},
                     stop_path=str(d / (rid + ".stop")),
                     state_path=str(d / (rid + ".state")))
    run.proc = proc
    run.save()
    mgr.history.insert(0, run)
    mgr.active[rid] = run
    out, err = mgr.stop_run(rid, by="alice")
    assert err is None and out.stopping is True
    saved = json.load(open(d / (rid + ".json")))
    assert saved["stopping"] is True and saved["stopping_by"] == "alice"
    assert saved["stopping_at"]
    proc.done = True
    deadline = time.time() + 15
    while time.time() < deadline and run.status == "running":
        time.sleep(0.2)
    saved = json.load(open(d / (rid + ".json")))
    assert saved["status"] == "stopped" and saved["end_reason"] == "user"
    assert saved["end_by"] == "alice" and saved["end_at"]
    assert saved["stopping"] is False


def test_stop_orphan_without_pid_writes_stop_file(tmp_path, monkeypatch):
    """定位不到 pid 时：写 stop 文件（benchmark hold 循环轮询它）+ 状态收敛。"""
    d = tmp_path / "runs"
    mgr = runmgr.RunManager()
    rid = "rORPHAN2"
    stop = d / (rid + ".stop")
    run = runmgr.Run(rid, "benchmark", "orphan", [],
                     str(d / (rid + ".log")),
                     meta={}, stop_path=str(stop),
                     state_path=str(d / (rid + ".state")))
    run.status = "running"
    run.save()
    mgr.history.insert(0, run)
    monkeypatch.setattr(mgr, "_reap_remote_async", lambda r: None)
    out, err = mgr.stop_orphan(rid, by="alice")
    assert err is None
    assert stop.exists(), "stop file is the cooperative teardown channel"
    assert out.status == "stopped" and out.stopping is False
    assert out.end_reason == "user" and out.end_by == "alice"


def _run_json(d, rid, status, pid=None, meta=None, t0=None):
    with open(os.path.join(str(d), rid + ".json"), "w", encoding="utf-8") as f:
        json.dump({"id": rid, "kind": "benchmark", "cmd": "x", "argv": [],
                   "status": status, "rc": None, "pid": pid,
                   "t0": t0 or time.time(), "meta": meta or {}}, f)


def test_reattach_repairs_wrongly_finalized_run(tmp_path, monkeypatch):
    """被误判成 stopped 的 run：进程仍在 → reattach 修回 running 并可停止。"""
    d = tmp_path / "runs"
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    rid = "rREATTACH"
    stop = d / (rid + ".stop")
    _run_json(d, rid, "stopped", meta={"instance": "i1",
                                      "request": {"flags": {}}})
    (d / (rid + ".log")).write_text("[benchmark] running\n", encoding="utf-8")
    proc = subprocess.Popen([sys.executable, "-c",
                             "import time; time.sleep(60)",
                             "--stop-file", str(stop)],
                            start_new_session=True)
    try:
        mgr = runmgr.RunManager()
        assert rid not in mgr.active              # 终态记录启动时不接管
        run, err = mgr.reattach(rid)
        assert err is None and run.status == "running"
        assert rid in mgr.active and run.pid == proc.pid
        assert json.load(open(d / (rid + ".json")))["status"] == "running"
        # 幂等
        run2, err = mgr.reattach(rid)
        assert err is None and run2.status == "running"
        # 停止仍然可用
        mgr.stop_run(rid)
        deadline = time.time() + 15
        while time.time() < deadline and rid in mgr.active:
            time.sleep(0.2)
        assert json.load(open(d / (rid + ".json")))["status"] == "stopped"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_reattach_without_process_keeps_status(tmp_path, monkeypatch):
    d = tmp_path / "runs"
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    _run_json(d, "rGONE", "stopped")
    mgr = runmgr.RunManager()
    run, err = mgr.reattach("rGONE")
    assert err is None and run.status == "stopped"
    assert "rGONE" not in mgr.active
    assert json.load(open(d / "rGONE.json"))["status"] == "stopped"


def test_reattach_without_process_converges_running(tmp_path, monkeypatch):
    """重连找不到存活进程：立即收敛终态并写原因（不再永久卡 running）。"""
    d = tmp_path / "runs"
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    (d / "rLOST.log").write_text("[benchmark] no summary\n", encoding="utf-8")
    _run_json(d, "rLOST", "running")
    (d / "rUSR.log").write_text("[benchmark] ticking\n", encoding="utf-8")
    _run_json(d, "rUSR", "running")
    with open(d / "rUSR.json", encoding="utf-8") as f:
        doc = json.load(f)
    doc.update({"stopping": True, "stopping_by": "bob",
                "stopping_at": time.time()})
    json.dump(doc, open(d / "rUSR.json", "w", encoding="utf-8"))
    mgr = runmgr.RunManager()
    monkeypatch.setattr(mgr, "_reap_remote_async", lambda r: None)
    run, err = mgr.reattach("rLOST")
    assert err is None and run.status == "aborted"
    assert run.end_reason == "lost_after_restart"
    assert "rLOST" not in mgr.active
    saved = json.load(open(d / "rLOST.json"))
    assert saved["status"] == "aborted"
    assert saved["end_reason"] == "lost_after_restart"
    run2, err = mgr.reattach("rUSR")
    assert err is None and run2.status == "stopped"
    assert run2.end_reason == "user" and run2.end_by == "bob"
    assert "rUSR" not in mgr.active


def test_recover_keeps_fresh_log_running_then_finalizes_stale(tmp_path, monkeypatch):
    """启动恢复：无 pid 但日志仍新鲜 → 保持 running（不误判）；日志过期 → 终态。"""
    d = tmp_path / "runs"
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    fresh = d / "rFRESH.log"
    stale = d / "rSTALE.log"
    fresh.write_text("[benchmark] ticking\n", encoding="utf-8")
    stale.write_text("[benchmark] no summary\n", encoding="utf-8")
    old = time.time() - 3600
    os.utime(str(stale), (old, old))
    _run_json(d, "rFRESH", "running")
    _run_json(d, "rSTALE", "running")
    mgr = runmgr.RunManager()
    assert not mgr.active
    assert json.load(open(d / "rFRESH.json"))["status"] == "running"
    assert json.load(open(d / "rSTALE.json"))["status"] == "aborted"


def test_parse_ts_dir_accepts_old_and_new_log_markers(tmp_path, monkeypatch):
    """日志文案改版（results root -> Results）后 ts_dir 仍能解析（产物/报表入口）。"""
    from webui.backend.paths import ROOT
    d = tmp_path / "runs"
    monkeypatch.setattr(runmgr, "RUNS_DIR", str(d))
    abs_ts = os.path.join(ROOT, "outputs", "20260101-0000")
    for rid, marker in (("rOLD", "results root: "), ("rNEW", "Results: ")):
        log = d / (rid + ".log")
        log.write_text("[benchmark] {} {}\n".format(marker, abs_ts),
                       encoding="utf-8")
        run = runmgr.Run(rid, "benchmark", "x", [], str(log))
        run.parse_ts_dir()
        assert run.ts_dir == "outputs/20260101-0000", rid


if __name__ == "__main__":
    fails = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print("PASS", name)
            except AssertionError as exc:
                fails += 1
                print("FAIL", name, exc)
    sys.exit(1 if fails else 0)
