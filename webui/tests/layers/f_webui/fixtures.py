"""F 层输入夹具：线程内真实 server + 隔离数据目录 + E 产物树复刻。

隔离手法：router 在 import 时把 ``paths`` 常量绑定成模块属性，因此
monkeypatch 这些**模块属性**（而不是 paths 模块）就能把 outputs / runs /
schedule 指到 tmp；真实仓库树只读、从不写入。生产路径常量保持原样。

run 生命周期用例按计划 §6① 的裁定：不跑真 benchmark，monkeypatch
``runmgr._popen``（假子进程只写日志并按 rc 收敛），状态机由真实 MGR 轮询驱动。
"""
import json
import os
import threading
import urllib.error
import urllib.request

from webui.backend import runmgr
from webui.backend.main import create_server
from webui.backend.routers import outputs as outputs_router
from webui.backend.routers import runs as runs_router
from webui.backend.routers import schedule as schedule_router

TS = "20260101-0000"
CFG = "w1"
RID = "r20260101-000000-001"


class Api(object):
    """urllib JSON 客户端（与 WebUI 前端同一条 HTTP 面）。"""

    def __init__(self, base):
        self.base = base

    def req(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))


class _Guard(object):
    """退出 with 时关闭 server（避免测试间端口/线程泄漏）。"""

    def __init__(self, httpd):
        self.httpd = httpd

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()
        return False


def start_server(monkeypatch, tmp_path, prepare=None):
    """起线程内真实 server，数据面目录全部指到 tmp。

    返回 ``(Api, dirs, guard)``；用法::

        api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
        with guard:
            code, body = api.req("GET", "/api/status")

    - outputs / runs / schedule 三个数据根 → tmp
    - ``runmgr.MGR`` 换成从 tmp runs 目录加载的新实例（历史隔离）
    - ``routers.runs.ROOT`` 保持真实仓库根：run 请求里的 selector/flags
      是真实配置文件路径，校验语义与生产一致
    """
    root = str(tmp_path)
    outs = os.path.join(root, "outputs")
    runs = os.path.join(root, "runs")
    sched = os.path.join(root, "schedule")
    for d in (outs, runs, sched):
        os.makedirs(d, exist_ok=True)
    dirs = {"root": root, "outputs": outs, "runs": runs, "schedule": sched}
    if prepare is not None:
        prepare(dirs)      # 预置产物必须在 MGR 加载历史之前

    monkeypatch.setattr(outputs_router, "ROOT", root)
    monkeypatch.setattr(outputs_router, "OUTPUTS_DIR", outs)
    monkeypatch.setattr(outputs_router, "RUNS_DIR", runs)
    monkeypatch.setattr(outputs_router, "READ_ROOTS", [outs, runs])
    monkeypatch.setattr(runs_router, "OUTPUTS_DIR", outs)
    monkeypatch.setattr(schedule_router, "SCHED_DIR", sched)
    monkeypatch.setattr(runmgr, "RUNS_DIR", runs)
    monkeypatch.setattr(runmgr, "MGR", runmgr.RunManager())

    httpd = create_server("127.0.0.1", 0)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    api = Api("http://127.0.0.1:{}".format(httpd.server_address[1]))
    return api, dirs, _Guard(httpd)


def write_json(path, obj):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)


def channel_flags(tmp_path):
    """三个绝对路径的通道配置（不依赖仓库里 gitignore 的 _ssh/_k8s 文件）。

    conflicts.run_identities 对不可解析/缺失文件按文件身份兜底，因此
    最小内容即可；两个 run 用同一组 flags 必然共享身份（409 用例依赖此）。
    """
    root = str(tmp_path / "channels")
    os.makedirs(root, exist_ok=True)
    cluster = os.path.join(root, "cluster.json")
    glob = os.path.join(root, "global.json")
    profile = os.path.join(root, "profile.json")
    write_json(cluster, {"nodes": {"node1": {"ip": "10.0.0.1"}}})
    write_json(glob, {})
    write_json(profile, {})
    return {"deploy": "ssh", "dry_run": True, "cluster": cluster,
            "global": glob, "profile": profile}


class FakeProc(object):
    """假子进程：poll() 先返回 None ``polls`` 次再返回 ``rc``。"""

    def __init__(self, rc, polls=0):
        self.pid = 424242
        self._rc = rc
        self._left = polls

    def poll(self):
        if self._rc is None:
            return None
        if self._left > 0:
            self._left -= 1
            return None
        return self._rc


def fake_popen(monkeypatch, lines=(), rc=0, polls=0):
    """把 runmgr._popen 换成假实现：写日志行 + 返回 FakeProc。"""
    def _fake(argv_or_cmd, log_fh, shell=False, env=None):
        if lines:
            log_fh.write(("\n".join(lines) + "\n").encode("utf-8"))
            log_fh.flush()
        return FakeProc(rc, polls)
    monkeypatch.setattr(runmgr, "_popen", _fake)


def wait_status(api, rid, want=None, timeout=10.0):
    """轮询 /api/runs/<rid> 直到状态落在 want（或非 running）。"""
    import time
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        code, body = api.req("GET", "/api/runs/" + rid)
        if code != 200:
            return code, body
        last = body
        if want is not None:
            if body.get("status") in want:
                return 200, body
        elif body.get("status") != "running":
            return 200, body
        time.sleep(0.2)
    return 200, last


def make_run_artifacts(dirs, ts=TS, cfg=CFG, rid=RID, status="done", rc=0):
    """复刻 E 层产物树 + run 记录（F 只读它们）。

    outputs/<ts>/benchmark_detail.csv、<cfg>.csv、logs/<cfg>/report/<unit>/
    {report.html,meta.json,data.js,reduced.json}；runs/<rid>.json + .log。
    """
    ts_dir = os.path.join(dirs["outputs"], ts)
    unit = os.path.join(ts_dir, "logs", cfg, "report", "8KB")
    os.makedirs(unit, exist_ok=True)
    with open(os.path.join(ts_dir, "benchmark_detail.csv"), "w",
              encoding="utf-8") as f:
        f.write("config_name,scenario,role,operation\n")
        f.write("{},basic,rank,put\n".format(cfg))
    with open(os.path.join(ts_dir, cfg + ".csv"), "w", encoding="utf-8") as f:
        f.write("scenario,stage,operation\n")
        f.write("basic,run,put\n")
    with open(os.path.join(unit, "report.html"), "w", encoding="utf-8") as f:
        f.write("<!doctype html><html><!-- tpl:basic --></html>\n")
    write_json(os.path.join(unit, "meta.json"),
               {"scenario": "basic", "engine": "python"})
    write_json(os.path.join(unit, "reduced.json"),
               {"meta": {"scenario": "basic", "engine": "python"},
                "sizes": {"64KB": {"summary": {}}}, "instances": []})
    with open(os.path.join(unit, "data.js"), "w", encoding="utf-8") as f:
        f.write("window.__MC_FULL__ = {};\n")

    write_json(os.path.join(dirs["runs"], rid + ".json"), {
        "id": rid, "kind": "benchmark", "cmd": "python main.py",
        "argv": [], "status": status, "rc": rc,
        "t0": 1.0, "t1": 2.0, "ts_dir": "outputs/" + ts, "meta": {}})
    with open(os.path.join(dirs["runs"], rid + ".log"), "w",
              encoding="utf-8") as f:
        f.write("[rank] rank half started\n")
        f.write("[recall] recall half started\n")
        f.write("[webui] plain line\n")
        f.write("SUMMARY: all 1 scenarios OK\n")
    return {"ts": ts, "cfg": cfg, "rid": rid, "ts_dir": ts_dir, "unit": unit}
