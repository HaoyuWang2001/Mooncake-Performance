"""E2E 驱动（格矩阵 × 基底）：只门控、不重启栈（Q9/Q17/Q19/Q20/Q24）。

- 基底：`k8s-lab`（WebUI API + k8s 栈，只做门控）与 `mock`（本地 mock 集群，
  真实 ssh/scp + 真实客户端代码）。`contract-only` 格跳过（真机验证走阶段边界）。
- 每个格只跑一次 run；checks 只读产物，不接触 lab。
- 被执行的代码在 lab 沙箱（mp root）里，而不是本工作树：记录 sandbox HEAD，
  与工作树不一致时打印警告（e2e 前需先把沙箱 git pull 到目标分支）。
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.request

import pytest

_HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(_HERE)))
MP = "http://127.0.0.1:8500"


def _matrix():
    with open(os.path.join(_HERE, "matrix.json"), encoding="utf-8") as f:
        return json.load(f)


class RunArtifacts(object):
    """一次真实 run 的产物集合（checks 只读它，不接触 lab）。"""
    def __init__(self, ts_dir, cfg_name, meta=None, cell=None):
        self.ts_dir = ts_dir
        self.cfg_name = cfg_name
        self.meta = meta or {}
        self.cell = cell or {}
        self.benchmark_log = os.path.join(ts_dir, "benchmark.log")
        self.detail_csv = os.path.join(ts_dir, "benchmark_detail.csv")
        self.cfg_csv = os.path.join(ts_dir, cfg_name + ".csv")
        self.logs_dir = os.path.join(ts_dir, "logs", cfg_name)
        self.report_dir = os.path.join(self.logs_dir, "report")
        self.unit_dir = self._find_unit()
        self.data_js = os.path.join(self.unit_dir, "data.js")
        self.report_html = os.path.join(self.unit_dir, "report.html")
        self.meta_json = os.path.join(self.unit_dir, "meta.json")
        self.reduced_json = os.path.join(self.unit_dir, "reduced.json")

    def _find_unit(self):
        if not os.path.isdir(self.report_dir):
            return self.report_dir
        for name in os.listdir(self.report_dir):
            p = os.path.join(self.report_dir, name)
            if os.path.isdir(p) and os.path.isfile(
                    os.path.join(p, "report.html")):
                return p
        return self.report_dir


def _req(method, url, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def _delete_instance(iid):
    """Best-effort 删除 e2e 建的实例（只清表单快照，run 记录/outputs 保留）。

    e2e 每格都通过 API 新建实例（name=e2e-<cell id>）；成功跑完即删，
    避免 WebUI 实例列表被每轮 e2e 的同名卡片灌满。失败不影响测试结论。"""
    try:
        _req("DELETE", MP + "/api/instances/" + iid)
    except Exception:
        pass


def _ssh(ctl, key, remote_cmd):
    return subprocess.run(
        ["ssh", "-i", key, "-o", "StrictHostKeyChecking=no",
         "-o", "ConnectTimeout=6", "-o", "LogLevel=ERROR",
         "haoyu@%s" % ctl, remote_cmd],
        capture_output=True, text=True, timeout=30).stdout


def _rank_images(key, ctl):
    """mooncake-rank 全部 pod 的 spec 镜像（去重后的列表）。"""
    out = _ssh(ctl, key, "kubectl -n mooncake-rank get pods -o jsonpath="
                         "'{.items[*].spec.containers[*].image}'")
    return sorted(set(out.split()))


def _mp_ok():
    try:
        d = _req("GET", MP + "/api/status")
        return d.get("active_run") is None
    except Exception:
        return False


def _ns_absent(out):
    """mc-bench 探测标记 -> 命名空间是否确实不存在。

    只认显式 ABSENT 标记：ssh/kubectl 失败或空输出一律按「未就绪」处理。
    不能按文本搜 "mc-bench"——kubectl 的 NotFound 报错本身就含这个名字，
    旧判定因此永远返回 False（E2E 被静默 skip，事故 20261201）。"""
    lines = (out or "").strip().splitlines()
    return bool(lines) and lines[-1].strip() == "ABSENT"


def _ns_status():
    """返回 'ABSENT' / 'PRESENT' / ''（探测失败）。"""
    try:
        from .image_policy import controller_info
        ctl, key = controller_info()
        out = _ssh(ctl, key,
                   "kubectl get ns -o name 2>/dev/null | "
                   "grep -qx namespace/mc-bench && echo PRESENT || echo ABSENT")
        return out.strip().splitlines()[-1].strip() if out.strip() else ""
    except Exception:
        return ""


def _sandbox_root():
    return _req("GET", MP + "/api/status").get("root") or ""


def _sandbox_head(root):
    if not root or not os.path.isdir(root):
        return ""
    try:
        return subprocess.run(
            ["git", "-C", root, "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:
        return ""


def _worktree_head():
    try:
        return subprocess.run(
            ["git", "-C", ROOT, "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:
        return ""


def _stage_config(mp_root, rel_path):
    """把仓库内的 e2e 负载配置投放到沙箱（mp root）的 gitignored 目录。

    沙箱是独立 checkout，未合并到目标分支时仓库内新配置不存在；API 只接受
    mp root 下的配置路径。投放目录 `configs/local/e2e/` 与 lab 本地配置同级，
    不会被 git 跟踪。"""
    src = os.path.join(ROOT, rel_path)
    assert os.path.isfile(src), "e2e 配置缺失: " + src
    dst_dir = os.path.join(mp_root, "configs", "local", "e2e")
    os.makedirs(dst_dir, exist_ok=True)
    name = os.path.basename(src)
    dst = os.path.join(dst_dir, name)
    with open(src, "rb") as f:
        payload = f.read()
    old = None
    if os.path.isfile(dst):
        with open(dst, "rb") as f:
            old = f.read()
    if old != payload:
        with open(dst, "wb") as f:
            f.write(payload)
    return os.path.join("configs", "local", "e2e", name)


def _run_k8s_lab(cell):
    if not _mp_ok():
        pytest.skip("mp 后端不可用（E2E 需要本地 lab :8500）")
    status = _ns_status()
    if status != "ABSENT":
        pytest.skip("k8s 栈未就绪或 mc-bench 命名空间状态未知/仍存在"
                    "（每轮仅一个 run；status={!r}）".format(status))
    from .image_policy import target_image, snapshot_image  # noqa: F401
    want = target_image()
    from .image_policy import controller_info
    ctl, key = controller_info()
    got = _rank_images(key, ctl)
    if got != [want]:
        pytest.skip("Mooncake 栈镜像与 E2E 目标不一致：pods={} target={}"
                    "（先按 lab 流程把栈拉到目标镜像，E2E 不负责重启）"
                    .format(got, want))
    mp_root = _sandbox_root()
    rel = _stage_config(mp_root, cell["config"])
    image_tag = want.rsplit(":", 1)[1]
    iid = _req("POST", MP + "/api/instances", {
        "name": "e2e-" + cell["id"],
        "selector": {"files": [rel]},
        "flags": {"deploy": "k8s", "monitor_mem": False,
                  "monitor_urma": False, "image_tag": image_tag}}).get(
                      "instance", {}).get("id")
    assert iid, "实例创建失败"
    rid = _req("POST", MP + "/api/instances/%s/run" % iid,
               {}).get("run", {}).get("id")
    assert rid, "run 启动失败"
    deadline = time.time() + 600
    status_v = ts_dir = None
    while time.time() < deadline:
        time.sleep(6)
        r = _req("GET", MP + "/api/runs/%s" % rid)
        r = r.get("run") or r
        status_v = r.get("status")
        ts_dir = r.get("ts_dir")
        if status_v in ("done", "failed", "stopped", "error"):
            break
    assert status_v == "done", "run 未成功完成（status=%s）" % status_v
    assert ts_dir, "无 ts_dir"
    if not os.path.isabs(ts_dir):
        ts_dir = os.path.join(mp_root, ts_dir)
    head = _sandbox_head(mp_root)
    local = _worktree_head()
    if head and local and head != local:
        print("[e2e][WARN] 沙箱 HEAD {} != 工作树 HEAD {}（e2e 执行的是沙箱代码；"
              "阶段验收前先 git -C {} pull 到目标分支）".format(
                  head, local, mp_root))
    cfg_name = os.path.splitext(os.path.basename(cell["config"]))[0]
    artifacts = RunArtifacts(ts_dir, cfg_name,
                             {"run_id": rid, "substrate": "k8s-lab",
                              "sandbox_head": head}, cell)
    # 成功跑完即删实例快照；失败/中断在断言处抛出，快照保留供排查。
    _delete_instance(iid)
    return artifacts


_RUN_DIR_RE = re.compile(r"^\d{8}-\d{4}(-\d+)?$")


def _newest_run(since):
    base = os.path.join(ROOT, "outputs")
    if not os.path.isdir(base):
        return None
    cands = []
    for name in os.listdir(base):
        p = os.path.join(base, name)
        if os.path.isdir(p) and _RUN_DIR_RE.match(name) \
                and os.path.getmtime(p) >= since - 1:
            cands.append((os.path.getmtime(p), p))
    return max(cands)[1] if cands else None


def _mock_ready():
    cluster = os.path.join(ROOT, "mock", "cluster.json")
    if not os.path.isfile(cluster):
        return False, ("缺少 mock/cluster.json（cp mock/cluster.example.json "
                       "mock/cluster.json）")
    try:
        with open(cluster, encoding="utf-8") as f:
            cfg = json.load(f)
    except (OSError, ValueError) as exc:
        return False, "mock/cluster.json 不可读: {}".format(exc)
    venv = (cfg.get("venvs") or {}).get("mock") or ""
    if not venv or not os.path.isfile(venv):
        return False, ("mock venv 未就绪（{}）：按 mock/README.md 注入 mock/mooncake"
                       .format(venv or "未配置"))
    probe = subprocess.run([venv, "-c", "import mooncake.store"],
                           capture_output=True, text=True, timeout=30)
    if probe.returncode != 0:
        return False, "mock venv 无法 import mooncake.store: " + probe.stderr[-200:]
    # P2：python map 强制 REQ digest（无直方图回退），mock venv 必须带 datasketches
    probe = subprocess.run([venv, "-c", "import datasketches"],
                           capture_output=True, text=True, timeout=30)
    if probe.returncode != 0:
        return False, ("mock venv 缺少 datasketches（python map 强制 digest）："
                       "把 lab venv 的 datasketches 装进 mock venv")
    return True, cluster


def _mock_overlay(base, etcd_port):
    """mock 基底的显式 e2e 覆盖（只写临时文件，不改用户 mock 配置）：

    - 单节点 ``store1``：mock 的全部节点都是 127.0.0.1，而 ssh 模式的 pipeline
      端口按节点编号（同一端口、不同 IP），多节点会撞端口；单节点下 writer
      (9101) 与 reader (9201) 端口基址不同即可；
    - 去掉 ``exclude_cpus``：开发机核心数少时会把 CPU 绑定池清空，与 mock 无关；
    - global 补 ``etcd_endpoints``（mock/etcd_server.py）与 ``store_total_size``
      （mock store 无容量探测；显式配置，不静默回退）。
    """
    with open(os.path.join(ROOT, "mock", "cluster.json"), encoding="utf-8") as f:
        cluster = json.load(f)
    cluster.pop("exclude_cpus", None)
    nodes = cluster.get("nodes") or {}
    if "store1" in nodes:
        cluster["nodes"] = {"store1": nodes["store1"]}
    cpath = os.path.join(base, "cluster.mock.json")
    with open(cpath, "w", encoding="utf-8") as f:
        json.dump(cluster, f, ensure_ascii=False, indent=1)
    src_g = os.path.join(ROOT, "configs", "_ssh", "global.json")
    if not os.path.isfile(src_g):
        return cpath, None
    with open(src_g, encoding="utf-8") as f:
        glob = json.load(f)
    if not glob.get("store_total_size"):
        glob["store_total_size"] = "1GB"
    glob["etcd_endpoints"] = "etcd://127.0.0.1:{}".format(etcd_port)
    # mock cluster 只注册了 venvs.mock；覆盖 lab 环境的 venv 选择，避免
    # 本地 configs/_ssh/global.json 指向 VM/真机 venv 时 mock 基底无法启动
    glob["venv"] = "mock"
    gpath = os.path.join(base, "global.mock.json")
    with open(gpath, "w", encoding="utf-8") as f:
        json.dump(glob, f, ensure_ascii=False, indent=1)
    return cpath, gpath


def _free_port():
    import socket
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    finally:
        s.close()


def _wait_health(url, timeout=6.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1) as r:
                if r.status == 200:
                    return True
        except Exception:
            time.sleep(0.2)
    return False


def _run_mock(cell, base):
    ok, info = _mock_ready()
    if not ok:
        pytest.skip(info)
    port = _free_port()
    etcd = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "mock", "etcd_server.py"),
         str(port)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        if not _wait_health("http://127.0.0.1:{}/health".format(port)):
            pytest.skip("mock/etcd_server.py 未就绪")
        cluster, glob = _mock_overlay(base, port)
        cfg = os.path.join(ROOT, cell["config"])
        assert os.path.isfile(cfg), "e2e 配置缺失: " + cfg
        started = time.time()
        cmd = [sys.executable, "main.py", "--ssh", "--config", cfg,
               "--cluster", cluster]
        if glob:
            cmd += ["--global", glob]
        proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True,
                              timeout=900)
        if proc.returncode != 0:
            raise AssertionError(
                "mock run 失败（{}）\nSTDOUT:\n{}\nSTDERR:\n{}".format(
                    " ".join(cmd), proc.stdout[-4000:], proc.stderr[-4000:]))
        ts_dir = _newest_run(started)
        assert ts_dir, "mock run 未产出 outputs/<ts>"
        cfg_name = os.path.splitext(os.path.basename(cfg))[0]
        return RunArtifacts(ts_dir, cfg_name,
                            {"run_id": None, "substrate": "mock"}, cell)
    finally:
        etcd.terminate()
        try:
            etcd.wait(timeout=5)
        except subprocess.TimeoutExpired:
            etcd.kill()


def _cells():
    return _matrix()["cells"]


@pytest.fixture(scope="session", params=_cells(), ids=lambda c: c["id"])
def cell(request):
    return request.param


@pytest.fixture(scope="session")
def cell_run(cell, tmp_path_factory):
    if not cell.get("supported"):
        pytest.skip(cell.get("reason") or "declared unsupported")
    substrate = cell.get("substrate")
    if substrate == "k8s-lab":
        return _run_k8s_lab(cell)
    if substrate == "mock":
        base = str(tmp_path_factory.mktemp("e2e-mock"))
        return _run_mock(cell, base)
    if substrate == "contract-only":
        pytest.skip(cell.get("reason") or "contract-only（真机验证走阶段边界）")
    pytest.skip("未知基底: {}".format(substrate))
