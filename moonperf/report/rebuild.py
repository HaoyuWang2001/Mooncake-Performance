"""E 层 · rebuild（--rebuild-report）：从已有运行的本地产物重建报表与 CSV。

只读本地：不重跑远端 map/reduce，只重建编排侧（渲染、CSV、overview）。
combined parent（rank+recall 父目录）递归重建全部子 run。

A 面债务：rebuild 需要「单个配置文件 + 祖先链合并」加载；A 的公共面按裁定
只有 ``load_run_specs``（唯一入口），故此处借用包内实现 ``_workload._load``，
继承根经 ``MC_CONFIGS_INHERIT_ROOT`` 临时切换（单线程重建，幂等恢复）。
"""
import csv
import glob
import json
import os
import time

from utils import load_json, log

from moonperf.config import _workload as _a_workload
from moonperf.core import paths as core_paths
from moonperf.report import _impl

ROOT = core_paths.ROOT
CONFIGS_DIR = core_paths.CONFIGS_DIR
RESULTS_DIR = core_paths.RESULTS_DIR


def collect_config_files(directory):
    return _a_workload._collect(directory)


def load_scenario_config(path, configs_root=None, users_root=None):
    """单配置合并加载（继承根可临时切换；见模块头的 A 面债务说明）。"""
    if not configs_root and not users_root:
        return _a_workload._load(path)
    old = os.environ.get("MC_CONFIGS_INHERIT_ROOT")
    old_users = os.environ.get("MC_CONFIGS_USERS_ROOT")
    if configs_root:
        os.environ["MC_CONFIGS_INHERIT_ROOT"] = configs_root
    if users_root:
        os.environ["MC_CONFIGS_USERS_ROOT"] = users_root
    try:
        return _a_workload._load(path)
    finally:
        for key, old_value in (("MC_CONFIGS_INHERIT_ROOT", old),
                               ("MC_CONFIGS_USERS_ROOT", old_users)):
            if old_value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old_value


REPORT_SCENARIOS = _impl.REPORT_SCENARIOS
_build_report_params = _impl._build_report_params
_collect_local_stats = _impl._collect_local_stats
_collect_local_traces = _impl._collect_local_traces
_kvtest_finalize_stage = _impl._kvtest_finalize_stage
_render_run_overview = _impl._render_run_overview
_report_module = _impl._report_module
_stats_window = _impl._stats_window
_unit_groups = _impl._unit_groups
_unit_of = _impl._unit_of
_write_detail_csv = _impl._write_detail_csv
write_scenario_csv = _impl.write_scenario_csv


# ---- _override_param ----
def _override_param(params, label, value):
    if value is None or value == "":
        return params
    for p in params:
        if p and p[0] == label:
            p[1] = value
            return params
    params.append([label, value])
    return params


# ---- _combined_run_children ----
def _combined_run_children(ts_dir):
    """Child run directories of a combined (rank+recall) parent: every
    direct subdirectory carrying its own logs/ (the rank/ and recall/ dirs
    of the rank-recall layout). Empty for plain single runs."""
    if not os.path.isdir(ts_dir):
        return []
    out = []
    for name in sorted(os.listdir(ts_dir)):
        if os.path.isdir(os.path.join(ts_dir, name, "logs")):
            out.append(os.path.join(ts_dir, name))
    return out


# ---- _load_overview_units ----
def _load_overview_units(child_dir):
    """Slim per-unit index written beside the child run's overview (input of
    the combined parent overview)."""
    path = os.path.join(child_dir, "report", "overview_units.json")
    if not os.path.isfile(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


# ---- _render_combined_overview ----
def _render_combined_overview(parent_dir):
    """One combined overview.html over every child run of a rank+recall-style
    parent.

    Merges the children's overview_units.json, re-anchors every unit report
    link to the parent report/ dir and renders the regular overview template:
    one card per config (rank + recall), each with direct links to that
    side's report.html files. WARN-only: never fails the caller. Shared by
    scripts/run_rank_recall.py (run end) and --rebuild-report (container
    parent rebuild)."""
    loaded = []
    for child in _combined_run_children(parent_dir):
        data = _load_overview_units(child)
        if data:
            loaded.append((os.path.basename(child), data))
        else:
            log("[parallel] {} 侧没有报表产物（失败或 --no-report），"
                "总览仅包含另一侧".format(os.path.basename(child)))
    if not loaded:
        log("[parallel] 未找到子报表索引（overview_units.json），"
            "跳过总览生成")
        return None
    ov_dir = os.path.join(parent_dir, "report")
    scenarios = []
    for _role, data in loaded:
        for unit in (data or {}).get("units") or []:
            sc = dict(unit.get("sc") or {})
            html_path = unit.get("report_html") or ""
            sc["report_rel"] = (os.path.relpath(html_path, ov_dir)
                                .replace(os.sep, "/")) if html_path else ""
            sc["unit"] = unit.get("unit") or sc.get("unit") or ""
            scenarios.append(sc)
    if not scenarios:
        return None
    by_node = {}
    for sc in scenarios:
        for n in sc.get("nodes") or []:
            e = by_node.setdefault(n.get("node"), {"node": n.get("node"),
                                                    "pods": 0, "bytes": 0})
            e["pods"] += n.get("pods") or 0
            e["bytes"] += n.get("bytes") or 0
    started = next((str((sc.get("meta") or {}).get("started"))
                    for sc in scenarios
                    if (sc.get("meta") or {}).get("started")),
                   time.strftime("%Y-%m-%d %H:%M:%S"))
    run_meta = {
        "run": os.path.basename(parent_dir.rstrip(os.sep)) or parent_dir,
        "mode": "rank+recall",
        "started": started,
        "nodes": sorted(by_node.values(),
                        key=lambda x: -(x.get("bytes") or 0)),
    }
    # 现场索引：两侧的 namespace / 日志根天然不同（rank 与 recall 各一套
    # namespace），并列展示而不是取其一。
    for key in ("host_log_root", "remote_log_dir", "run_id", "k8s_namespace"):
        vals = []
        for sc in scenarios:
            v = (sc.get("meta") or {}).get(key)
            if v and str(v) not in vals:
                vals.append(str(v))
        if vals:
            run_meta[key] = " / ".join(vals)
    rp = _report_module()
    ov = rp.render_overview(
        run_meta, scenarios, ov_dir,
        rel_base=os.path.relpath(ov_dir, ROOT).replace(os.sep, "/"))
    log("[parallel] overview -> {}".format(
        os.path.relpath(ov, ROOT)))
    return ov


# ---- _snapshot_cfg_roots ----
def _snapshot_cfg_roots(ts_dir):
    """Instance-snapshot files roots for a (possibly nested child) run: its
    own snapshot/ and — for a rank+recall child — the shared parent's."""
    here = os.path.abspath(ts_dir.rstrip(os.sep))
    roots = [os.path.join(here, "snapshot", "files")]
    parent = os.path.dirname(here)
    if parent != here:
        roots.append(os.path.join(parent, "snapshot", "files"))
    return roots


# ---- _find_named_file ----
def _find_named_file(basename, roots):
    """First file with the exact basename under the given roots (walks
    everything, including _-prefixed dirs: cluster/global configs live in
    configs/_k8s, configs/_ssh). None when not found."""
    for root in roots:
        if not root or not os.path.isdir(root):
            continue
        for dirpath, _dirs, files in os.walk(root):
            for fn in sorted(files):
                if fn == basename:
                    return os.path.join(dirpath, fn)
    return None


def _live_cfg_roots():
    """实时配置回退根：workspace 模式仅用户家目录；local 才是仓库 configs/。"""
    try:
        user = core_paths.workspace_user()
    except ValueError:
        return []
    if user is not None:
        home = core_paths.user_config_home(user)
        return [home] if home and os.path.isdir(home) else []
    return [CONFIGS_DIR]


# ---- _rebuild_load_cfg ----
def _rebuild_load_cfg(ts_dir, log_dir, name):
    """Effective scenario config for one rebuilt config dir.

    Priority: report/cfg.json persisted by the run (authoritative — carries
    the runtime keys like _writer_count/_kvtest_key_pool) -> the instance
    snapshot archived under the run -> a repo config matching the basename
    (WARN: the file may have drifted since the run). Returns (cfg, source)
    with cfg=None when nothing usable was found."""
    path = os.path.join(log_dir, "report", "cfg.json")
    if os.path.isfile(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                cfg = json.load(f)
            if isinstance(cfg, dict) and cfg.get("scenario"):
                return cfg, "report/cfg.json"
        except (OSError, ValueError):
            pass
        log("[WARN] {}: {} is unreadable; falling back to the snapshot/"
            "repo config".format(name, os.path.relpath(path, ROOT)))
    want = name + ".json"
    for files_root in _snapshot_cfg_roots(ts_dir):
        configs_root = os.path.join(files_root, "configs")
        users_root = os.path.join(files_root, "workspace", "hub", "users")
        if not os.path.isdir(users_root):
            users_root = None
        found_all = collect_config_files(configs_root)
        if users_root:
            found_all += collect_config_files(users_root)
        for found in found_all:
            if os.path.basename(found) != want:
                continue
            try:
                cfg = load_scenario_config(found, configs_root=configs_root,
                                           users_root=users_root)
            except (RuntimeError, OSError, ValueError) as exc:
                log("[WARN] {}: snapshot config {} failed: {}".format(
                    name, found, exc))
                continue
            return cfg, "instance snapshot"
    for live_root in _live_cfg_roots():
        for found in collect_config_files(live_root):
            if os.path.basename(found) != want:
                continue
            try:
                cfg = load_scenario_config(found)
            except (RuntimeError, OSError, ValueError) as exc:
                log("[WARN] {}: repo config {} failed: {}".format(
                    name, found, exc))
                continue
            log("[WARN] {}: using the current repo config ({}); its values may "
                "have drifted since the run".format(name, found))
            return cfg, "repo config"
    return None, ""


# ---- _backfill_runtime_keys ----
def _backfill_runtime_keys(cfg, log_dir):
    """Recover runtime-only keys for a snapshot/repo-sourced config from the
    reduced.json products: the real per-role process counts and the resolved
    warmup window. Existing keys are never overwritten."""
    for red in sorted(glob.glob(os.path.join(
            log_dir, "report", "*", "reduced.json"))):
        try:
            with open(red, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            continue
        insts = data.get("instances") or []
        if insts:
            writers = sum(1 for it in insts
                          if str(it.get("role")) == "writer")
            readers = sum(1 for it in insts
                          if str(it.get("role")) == "reader")
            if writers:
                cfg.setdefault("_writer_count", writers)
            if readers:
                cfg.setdefault("_reader_count", readers)
        warm = (data.get("meta") or {}).get("warmup_s")
        if warm is not None:
            cfg.setdefault("_kvtest_warmup_duration", float(warm))
        return


# ---- _rebuild_cluster_context ----
def _rebuild_cluster_context(ts_dir, log_dir, args=None):
    """(cluster, store_nodes, mode) for a rebuilt CSV.

    The cluster/global configs are discovered by the basenames recorded in
    the unit meta products (instance snapshot first, repo configs second,
    the CLI args last). Degrades to (None, [], "") — the CSV then shows node
    names instead of management IPs and a blank topology column, but the
    metric columns stay complete."""
    names = {}
    meta_paths = [os.path.join(log_dir, "report", "meta.json")]
    meta_paths.extend(sorted(glob.glob(
        os.path.join(log_dir, "report", "*", "meta.json"))))
    for meta_path in meta_paths:
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                meta = json.load(f) or {}
        except (OSError, ValueError):
            continue
        for key in ("cluster_cfg", "global_cfg"):
            if meta.get(key) and not names.get(key):
                names[key] = os.path.basename(str(meta[key]))
        if names.get("cluster_cfg") and names.get("global_cfg"):
            break
    roots = _snapshot_cfg_roots(ts_dir) + _live_cfg_roots()
    cluster = None
    cluster_path = None
    if names.get("cluster_cfg"):
        cluster_path = _find_named_file(names["cluster_cfg"], roots)
        if cluster_path:
            try:
                cluster = load_json(cluster_path)
            except (OSError, ValueError):
                cluster = None
    globals_cfg = None
    if names.get("global_cfg"):
        gpath = _find_named_file(names["global_cfg"], roots)
        if gpath:
            try:
                globals_cfg = load_json(gpath)
            except (OSError, ValueError):
                globals_cfg = None
    if args is not None:
        if cluster is None:
            path = getattr(args, "cluster", None)
            if path and os.path.isfile(path):
                try:
                    cluster = load_json(path)
                    cluster_path = path
                except (OSError, ValueError):
                    cluster = None
        if globals_cfg is None:
            path = getattr(args, "global_cfg", None)
            if path and os.path.isfile(path):
                try:
                    globals_cfg = load_json(path)
                except (OSError, ValueError):
                    globals_cfg = None
    deploy = ""
    if cluster_path:
        parts = os.path.normpath(os.path.abspath(cluster_path)).split(os.sep)
        if "_k8s" in parts:
            deploy = "k8s"
        elif "_ssh" in parts:
            deploy = "ssh"
    elif args is not None:
        deploy = getattr(args, "deploy", "") or ""
    store_nodes = []
    if deploy != "k8s" and globals_cfg:
        store_nodes = globals_cfg.get("mooncake_store_nodes", []) or []
    return cluster, store_nodes, deploy


# ---- _rebuild_config_csv ----
def _rebuild_config_csv(name, log_dir, ts_dir, cfg, cluster, store_nodes):
    """Rewrite one config's per-config CSV via the very same
    write_scenario_csv the run used. Returns (rows, scenario).

    A rebuild that reproduces no rows (e.g. the python-engine raw logs were
    cleaned after a successful run) restores the run-time CSV instead of
    clobbering it and returns (None, None). Any product problem (missing
    reduced.json, missing digest tails) raises — the caller mirrors the
    run-time "CSV failure fails the run" contract."""
    out_csv = os.path.join(ts_dir, "{}.csv".format(name))
    backup = None
    if os.path.isfile(out_csv):
        try:
            with open(out_csv, "rb") as f:
                backup = f.read()
        except OSError:
            backup = None
    rows = write_scenario_csv(log_dir, cfg, os.path.basename(ts_dir),
                              os.path.join(log_dir, name + ".json"),
                              cluster, store_nodes, result_dir=ts_dir)
    if not rows and backup:
        with open(out_csv, "wb") as f:
            f.write(backup)
        log("[WARN] {}: the rebuilt CSV has no rows; kept the existing {}"
            .format(name, os.path.relpath(out_csv, ROOT)))
        return None, None
    log("[report] rebuilt {} CSV -> {}".format(
        name, os.path.relpath(out_csv, ROOT)))
    return rows, cfg.get("scenario")


# ---- _rebuild_csv_unit ----
def _rebuild_csv_unit(name, log_dir, ts_dir, args=None):
    """One config's CSV regeneration: config discovery -> runtime-key
    backfill -> cluster context -> write_scenario_csv.

    Returns (rows, scenario, mode): rows is None when skipped (no config
    found) or when the existing run-time CSV was kept; raises when
    regeneration started but failed."""
    cfg, src = _rebuild_load_cfg(ts_dir, log_dir, name)
    if cfg is None:
        log("[WARN] {}: no effective config found (report/cfg.json, "
            "instance snapshot, repo configs); CSV not rebuilt".format(name))
        return None, None, ""
    if src != "report/cfg.json":
        # snapshot/repo configs cannot know the runtime-resolved keys
        _backfill_runtime_keys(cfg, log_dir)
    cluster, store_nodes, deploy = _rebuild_cluster_context(ts_dir, log_dir, args)
    rows, scenario = _rebuild_config_csv(name, log_dir, ts_dir, cfg,
                                         cluster, store_nodes)
    return rows, scenario, deploy


# ---- _infer_csv_scenario ----
def _infer_csv_scenario(fields):
    """Scenario category of an existing per-config CSV, from its header."""
    if "key_pool_size" in fields:
        return "kvtest"
    if "notify_pipeline" in fields or "traffic_mode" in fields:
        return "pipeline"
    if "num_clients" in fields:
        return "basic"
    return ""


# ---- _read_back_csv_rows ----
def _read_back_csv_rows(ts_dir, name):
    """Rows + scenario category read back from an existing per-config CSV
    (the run wrote it; this rebuild could not regenerate it — cleaned
    intermediates, no discoverable config)."""
    path = os.path.join(ts_dir, "{}.csv".format(name))
    if not os.path.isfile(path):
        return None, None
    try:
        with open(path, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = [dict(r) for r in reader]
            fields = reader.fieldnames or []
    except (OSError, ValueError) as exc:
        log("[WARN] read back {}: {}".format(path, exc))
        return None, None
    return rows, _infer_csv_scenario(fields)


# ---- rebuild_reports ----
def rebuild_reports(ts, args=None):
    """--rebuild-report: regenerate the reports for an existing run purely
    from LOCAL artifacts (pulled stats and/or raw logs, kvtest partial/
    reduced products and the per-config CSVs built from them). Covers the
    "run finished but report generation failed" case without touching the
    remote side. A combined rank+recall parent (whose logs/ only exist in
    the child run dirs) recurses into every child and re-renders the parent
    overview afterwards. Returns the process exit code."""
    ts_dir = os.path.join(RESULTS_DIR, ts)
    if not os.path.isdir(os.path.join(ts_dir, "logs")):
        children = _combined_run_children(ts_dir)
        if children:
            rc = 0
            produced_any = False
            for child in children:
                crc, produced = _rebuild_single_run(child, args)
                produced_any = produced_any or produced
                if crc and not produced:
                    # a child with nothing local at all (failed before any
                    # product): WARN, never fails the whole parent rebuild
                    log("[WARN] {}: no local products; child skipped".format(
                        os.path.basename(child)))
                else:
                    rc = crc or rc
            if not produced_any:
                log("[ERROR] rebuild: no local products under any child of "
                    "{}".format(os.path.relpath(ts_dir, ROOT)))
                rc = 1
            try:
                ov = _render_combined_overview(ts_dir)
                if ov:
                    log("[report] overview -> {}".format(
                        os.path.relpath(ov, ROOT)))
            except Exception as exc:
                log("[WARN] combined overview rebuild failed: {}".format(exc))
            return rc
        log("[ERROR] no logs directory under {}".format(
            os.path.relpath(ts_dir, ROOT)))
        return 2
    return _rebuild_single_run(ts_dir, args)[0]


# ---- _rebuild_single_run ----
def _rebuild_single_run(ts_dir, args=None):
    """Rebuild one run directory: reports + CSVs + run-level overview.

    Purely local: no remote map/reduce is re-run, only the orchestrator-side
    stages (kvtest finalize/render, python-engine reduce/render, CSV
    aggregation) over the artifacts already on this machine."""
    logs_root = os.path.join(ts_dir, "logs")
    rp = _report_module()
    echarts = os.path.join(ROOT, "webui", "web", "vendor", "echarts.min.js")
    accs = []            # [{data, report_html, unit}] — overview input
    config_names = []    # every config dir visited (CSV read-back scope)
    csv_units = {}       # name -> (rows, scenario) regenerated this pass
    csv_failures = []
    overview_mode = ""

    def _csv_step(cfg_name, log_dir):
        """One config's CSV regeneration with WARN/failure tracking."""
        nonlocal overview_mode
        try:
            rows, scenario, mode = _rebuild_csv_unit(
                cfg_name, log_dir, ts_dir, args)
        except Exception as exc:
            if "requires report/<unit>/reduced.json" in str(exc):
                # 旧 run 不迁移：没有 reduced 就保留既有 CSV，WARN 跳过
                log("[WARN] {}: legacy run without reduced.json; CSV kept "
                    "unchanged".format(cfg_name))
                return
            log("[WARN] {}: CSV rebuild failed: {}".format(cfg_name, exc))
            csv_failures.append(cfg_name)
            return
        if rows is not None:
            csv_units[cfg_name] = (rows, scenario)
        if mode and not overview_mode:
            overview_mode = mode

    for name in sorted(os.listdir(logs_root)):
        d = os.path.join(logs_root, name)
        if not os.path.isdir(d) or name == "report":
            continue
        config_names.append(name)
        _kv_partials = sorted(glob.glob(os.path.join(
            d, "report", "*", "partial.json.gz")))
        _kv_reds = sorted(glob.glob(os.path.join(
            d, "report", "*", "reduced.json")))
        if _kv_partials or _kv_reds:
            # kvtest units rebuild from the two-stage products only: the
            # orchestrator keeps partial (digests) + reduced (final); no
            # samples/map input exists locally by design.
            if _kv_partials:
                try:
                    _kvtest_finalize_stage(d)
                except Exception as exc:
                    log("[WARN] {}: kvtest finalize skipped: {}".format(
                        name, exc))
            for red in sorted(glob.glob(os.path.join(
                    d, "report", "*", "reduced.json"))):
                unit = os.path.basename(os.path.dirname(red))
                try:
                    with open(red, "r", encoding="utf-8") as f:
                        data = json.load(f)
                    out_d = os.path.dirname(red)
                    html, _dj = rp.render_scenario(
                        data, out_d, echarts,
                        rel_base=os.path.relpath(out_d, ROOT)
                        .replace(os.sep, "/"))
                except Exception as exc:
                    log("[WARN] {}/{}: report rebuild skipped: {}".format(
                        name, unit, exc))
                    continue
                accs.append({"data": data, "report_html": html,
                             "unit": unit})
                log("[report] rebuilt {} · {} -> {}".format(
                    name, unit, os.path.relpath(html, ROOT)))
            # CSV needs reduced.json (finalize above); even a render failure
            # leaves it on disk, so regeneration is attempted regardless
            _csv_step(name, d)
            continue
        stats = _collect_local_stats(d)
        if not stats:
            rep = os.path.join(d, "report")
            has_report = os.path.isdir(rep) and any(
                os.path.isfile(os.path.join(rep, x, "report.html"))
                for x in os.listdir(rep)
                if os.path.isdir(os.path.join(rep, x)))
            if has_report:
                log("[ERROR] {}: intermediates were cleaned after success "
                    "(only report/ and profiling/ kept); rebuild unavailable. "
                    "Reports and data.js remain usable. Use "
                    "--keep-intermediates (or MC_KEEP_INTERMEDIATES=1) when "
                    "running".format(name))
            else:
                log("[WARN] {}: no stats/raw logs locally; skipped".format(
                    name))
            continue
        probe = rp.load(stats[:1])
        roles = {(st.get("meta") or {}).get("role") for st in probe}
        if any((st.get("meta") or {}).get("format") == "kvtest_samples"
               for st in probe):
            mode = "kvtest"
        else:
            mode = "pipeline" if roles & {"writer", "reader"} else "basic"
        traces_all = _collect_local_traces(d)
        # legacy merged meta (pre-unit layout) is still honoured as fallback
        saved = {}
        try:
            with open(os.path.join(d, "report", "meta.json"),
                      "r", encoding="utf-8") as f:
                saved = json.load(f) or {}
        except (OSError, ValueError):
            saved = {}
        if saved.get("mode"):
            mode = saved["mode"]
        # 归一化旧产物：mode="kvtest" 曾把引擎写进形态槽位
        _engine = saved.get("engine") or (
            "kvtest" if mode == "kvtest" else "python")
        mode = (saved.get("scenario")
                or (saved.get("mode") if saved.get("mode") in REPORT_SCENARIOS
                    else None)
                or ("pipeline" if _engine == "kvtest" else
                    (mode if mode in REPORT_SCENARIOS else "basic")))
        units = _unit_groups(stats, mode)
        traces_by_unit = {}
        for tp in traces_all:
            key, _n, _l, _c, _t, _s = _unit_of(tp, mode)
            traces_by_unit.setdefault(key, []).append(tp)
        for key, u in units.items():
            loaded = rp.load(u["paths"])
            if not loaded:
                continue
            t0, t1, wcut = _stats_window(loaded)
            # 单元级 meta.json（新布局）优先，旧合并 meta 兜底
            usaved = {}
            try:
                with open(os.path.join(d, "report", u["name"], "meta.json"),
                          "r", encoding="utf-8") as f:
                    usaved = json.load(f) or {}
            except (OSError, ValueError):
                usaved = {}
            base = usaved or saved
            # 恢复 run 时参数，但把「客户端总数 / 节点数」按本次实际加载的
            # stats 重算（历史 run 的旧 params 可能含已修复的幽灵客户端）
            n_nodes = len({(st.get("meta") or {}).get("node")
                           for st in loaded
                           if (st.get("meta") or {}).get("node")})
            n_clients = (u["c"] if (mode == "basic" and u["c"])
                         else len(loaded))
            params = []
            for pr in (base.get("params") or []):
                if pr and pr[0] == "开始时间":
                    continue          # 开始时间已在页脚副标题给出
                if pr and pr[0] == "客户端总数":
                    params.append(["客户端总数", n_clients])
                elif pr and pr[0] == "节点数" and n_nodes:
                    params.append(["节点数", n_nodes])
                else:
                    params.append(pr)
            if params:   # 派生字段缺失时补上（历史 params 可能没有）
                keys = {p[0] for p in params if p}
                if "客户端总数" not in keys:
                    params.append(["客户端总数", n_clients])
                if n_nodes and "节点数" not in keys:
                    params.append(["节点数", n_nodes])
            if not params and _engine == "kvtest":
                # no scenario meta.json (failed/best-effort run): rebuild the
                # params card from what the map products know
                # prefer the C++ summary wall over the sample span (the
                # span can be shorter when the last requests land early)
                wall = max(
                    [float((p or {}).get("wall_s") or 0)
                     for st in loaded
                     for kind, p in (st.get("summaries") or [])
                     if kind == "summary"]
                    + [float((st.get("meta") or {}).get("wall_s") or 0)
                       for st in loaded] + [0.0])
                params = _build_report_params(
                    {"scenario": "kvtest", "data_size": [u["size"]],
                     "duration": int(round(wall)) if wall > 0 else None},
                    {"unit_size": u["size"], "unit_clients": None,
                     "unit_threads": None, "clients": n_clients,
                     "scenario": mode, "engine": _engine},
                    nodes=n_nodes)
            # 单元只显示自己的 size / combo
            params = _override_param(params, "数据大小", u["size"])
            if mode == "basic":
                params = _override_param(params, "客户端数", u["c"])
                params = _override_param(params, "线程数", u["t"])
            n_clients = (u["c"] if (mode == "basic" and u["c"])
                         else len(loaded))
            # P1-B：重建同样以数据最早采样时刻作为「测试开始于」
            _started = (time.strftime("%Y-%m-%d %H:%M:%S",
                                      time.localtime(t0))
                        if t0 is not None else
                        (base.get("started")
                         or time.strftime("%Y-%m-%d %H:%M:%S")))
            meta = {
                "config": name, "mode": mode,
                "scenario": mode, "engine": _engine,
                "deploy": base.get("deploy") or "",
                "launch_mode": base.get("launch_mode") or "",
                "clients": n_clients,
                "qps_target": base.get("qps_target") or 0,
                "protocol": base.get("protocol") or "",
                "started": _started,
                "early_stop": False,      # unknown for historical runs
                "cluster_cfg": base.get("cluster_cfg") or "",
                "global_cfg": base.get("global_cfg") or "",
                "profile_cfg": base.get("profile_cfg") or "",
                "unit": u["label"],
                "unit_size": u["size"],
                "unit_clients": u["c"],
                "unit_threads": u["t"],
                "params": params,
            }
            data = rp.reduce_scenario(
                loaded, meta,
                monitors=rp.reduce_monitors(d, t0=t0, t1=t1,
                                            warmup_cutoff=wcut),
                traces=rp.load(traces_by_unit.get(key, [])),
                monitor_sites=rp.reduce_monitor_sites(d))
            out_d = os.path.join(d, "report", u["name"])
            # 回写修正后的 meta.json：后续重建/打开读到一致的参数
            try:
                os.makedirs(out_d, exist_ok=True)
                with open(os.path.join(out_d, "meta.json"), "w",
                          encoding="utf-8") as f:
                    json.dump(meta, f, ensure_ascii=False, indent=1)
            except OSError:
                pass
            html, _dj = rp.render_scenario(
                data, out_d, echarts,
                rel_base=os.path.relpath(out_d, ROOT).replace(os.sep, "/"))
            log("[report] rebuilt {} · {} -> {}".format(
                name, u["label"], os.path.relpath(html, ROOT)))
            accs.append({"data": data, "report_html": html,
                         "unit": u["label"]})

        # CSV for the python engine too (stats/raw logs still local for
        # failed/STOPped runs; a cleaned successful run keeps its run-time
        # CSV via the read-back path in the assembly below)
        _csv_step(name, d)

    # --- run-level CSV assembly: rows regenerated this pass + the run-time
    # CSVs this pass could not regenerate (read back verbatim) ---
    all_rows = []
    categories = set()
    for name in config_names:
        rows, scenario = csv_units.get(name) or (None, None)
        if rows is None:
            rows, scenario = _read_back_csv_rows(ts_dir, name)
        if not rows:
            continue
        if scenario in ("pipeline", "kvtest"):
            categories.add(scenario)
            # detail keeps only the aggregated writer/reader TOTAL rows
            all_rows.extend([r for r in rows
                             if r.get("instance") == "TOTAL"])
        else:
            categories.add(scenario or "basic")
            all_rows.extend(rows)
    if all_rows:
        _write_detail_csv(ts_dir, categories, all_rows)
    else:
        log("[report] detail CSV unchanged (no rows regenerated or read "
            "back)")
    if not accs and not csv_units and not all_rows:
        log("[ERROR] rebuild: no local stats or raw logs found under {} — "
            "re-run with --pull-raw-logs, use --rebuild-report on the "
            "originating machine, or keep the intermediates next time with "
            "--keep-intermediates".format(os.path.relpath(logs_root, ROOT)))
        return 1, False
    # --- run-level overview from the units rebuilt this pass (also refreshes
    # overview_units.json — the combined-parent overview input) ---
    try:
        ov = _render_run_overview(ts_dir, overview_mode, accs=accs)
        if ov:
            log("[report] overview -> {}".format(os.path.relpath(ov, ROOT)))
    except Exception as exc:
        log("[WARN] overview report failed: {}".format(exc))
    if csv_failures:
        log("SUMMARY: rebuild done but CSV failed for: {}".format(
            ", ".join(csv_failures)))
        return 1, True
    return 0, True

