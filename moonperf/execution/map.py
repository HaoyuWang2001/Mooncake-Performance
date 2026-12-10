"""C 层 · 远端 map/pull 传输：客户端日志在节点/pod 内就地生成紧凑产物。

编排机只回传统计产物（stats/csvstats/trace），原始日志默认留在节点；
D/E 只读本地副本。与 benchmark.py 的 map 阶段同逻辑（实现为独立副本，
不改动冻结单体）。

入口只有一个：``map_and_pull(ctx, plan, deploy, entries)``，entries 由引擎
在拉起时按真实日志坐标登记（{worker, log, role, size}）。
"""
import importlib.util
import os
import posixpath
import shlex

from utils import log, log_detail

from moonperf.core import paths as core_paths
from moonperf.deployments import session as deploy_session

_MODS = {}

_ROLE_OPS = {"writer": "pipeline_write", "reader": "pipeline_read"}


def _script(name, filename):
    if name not in _MODS:
        path = os.path.join(core_paths.ROOT, "scripts", filename)
        spec = importlib.util.spec_from_file_location("mc_map_" + name, path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _MODS[name] = mod
    return _MODS[name]


def _digest_k(globals_cfg):
    """REQ sketch k（datasketches 不可用时 None，由 logstats 显式报错）。"""
    try:
        q = _script("quantiles", "quantiles.py")
    except Exception:                              # noqa: BLE001
        return None
    k = ((globals_cfg or {}).get("quantiles") or {}).get("req_k")
    return q.resolve_k(k) if k is not None else q.DEFAULT_K


def map_and_pull(ctx, plan, deploy, entries):
    """远端 map（每个客户端日志一个 map）→ 拉回紧凑产物。返回产物路径。"""
    entries = [e for e in (entries or []) if e.get("log")]
    if not entries:
        return []
    globals_cfg = ctx.get("globals") or {}
    py = deploy_session.resolve_venv(ctx["cluster"], globals_cfg) or "python3"
    scripts = plan.get("remote_dir") or ""
    digest_k = _digest_k(globals_cfg)
    produced = []
    for entry in entries:
        produced += _python_map(ctx, deploy, entry, py, scripts, digest_k)
    _pull_products(ctx, plan, deploy)
    return produced


def _python_map(ctx, deploy, entry, py, scripts, digest_k):
    """单日志：logstats --python-map-instance → stats + csvstats（节点侧）。"""
    log_path = entry["log"]
    stats_file = log_path + ".stats.json"
    csv_file = log_path + ".csvstats.json"
    cmd = ("{py} {script} --log {log} --remote-path {log}"
           " --python-map-instance --out-stats {stats}"
           " --out-csvstats {csv}").format(
               py=shlex.quote(py),
               script=shlex.quote(posixpath.join(scripts, "logstats.py")),
               log=shlex.quote(log_path),
               stats=shlex.quote(stats_file), csv=shlex.quote(csv_file))
    if entry.get("worker"):
        cmd += " --node {}".format(shlex.quote(str(entry["worker"])))
    role = entry.get("role")
    if role:
        cmd += " --role {}".format(shlex.quote(str(role)))
    if entry.get("size"):
        cmd += " --size {}".format(shlex.quote(str(entry["size"])))
    op = _ROLE_OPS.get(role)
    if op:
        cmd += " --op {}".format(shlex.quote(op))
    if digest_k is not None:
        cmd += " --digest-k {}".format(int(digest_k))
    if ctx.get("dry_run"):
        log_detail("[map] (dry-run) {} {}".format(entry["worker"], cmd))
        return []
    try:
        deploy.exec(ctx, entry["worker"], cmd)
    except Exception as exc:                       # noqa: BLE001
        log("[WARN] [map] logstats failed on {}: {}".format(
            entry.get("worker"), exc))
        return []
    log_detail("[map] {} -> stats+csvstats".format(
        os.path.basename(log_path)))
    return [stats_file, csv_file]


def _pull_products(ctx, plan, deploy):
    """拉回紧凑产物（原始日志由条件回拉负责）。"""
    log_dir = (plan or {}).get("remote_log_dir") or ""
    if not log_dir:
        return
    local = os.path.join(ctx["ts_dir"], "logs", plan.get("name") or "")
    for pattern in ("*.stats.json", "*.csvstats.json", "*.trace.json"):
        deploy.pull_files(ctx, plan, posixpath.join(log_dir, pattern), local)
