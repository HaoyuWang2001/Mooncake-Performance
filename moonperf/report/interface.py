"""E 层 · 报表：接口与真实实现（委托 _impl 的纯函数）。

约束：全部输入来自参数（不读 env / 时钟 / 模块全局）；相同参数 → 相同返回；
副作用只落在参数指定的输出路径上。

``--rebuild-report``（rebuild 家族）属 E2 批：本批显式抛错，避免静默成功。
"""
import glob
import os

from utils import log

from moonperf.report import _impl


class Reporter:
    def __init__(self):
        # 渲染累加器（overview 输入）：一次运行一个 Reporter 实例
        _impl._REPORT_ACC[:] = []

    def write_workload_report(self, ctx, workload, log_dir,
                              cluster_snapshot, store_nodes, *, early=False):
        """单个 workload：effective cfg 归档 → 报表（reduce+render）→ CSV。"""
        cfg = (workload or {}).get("workload", {}).get("cfg") or {}
        flags = _impl.Flags(dict(ctx.get("flags") or {},
                                 deploy=ctx.get("deploy")))
        ts = ctx.get("ts") or ""
        ts_dir = ctx.get("ts_dir")
        _impl._persist_effective_cfg(cfg, log_dir)
        engine = cfg.get("engine")
        scenario = cfg.get("scenario")
        if engine == "kvtest":
            _impl._kvtest_generate_reports(
                cfg, log_dir, flags, early_stop=early)
            rows = _impl.write_scenario_csv(
                log_dir, cfg, ts, cfg.get("__cfg_path__") or "",
                cluster_snapshot, store_nodes, result_dir=ts_dir)
        elif scenario == "pipeline":
            _impl._generate_reports(
                cfg, log_dir, flags, early_stop=early, mode="pipeline")
            rows = _impl.write_scenario_csv(
                log_dir, cfg, ts, cfg.get("__cfg_path__") or "",
                cluster_snapshot, store_nodes, result_dir=ts_dir)
        else:
            rows = _impl.write_scenario_csv(
                log_dir, cfg, ts, cfg.get("__cfg_path__") or "",
                cluster_snapshot, store_nodes, result_dir=ts_dir)
            _impl._generate_reports(
                cfg, log_dir, flags, early_stop=early, mode="basic")
        return rows

    def write_run_report(self, ctx, outcomes):
        """整次运行：benchmark_detail.csv + overview（+ 按 --png 画图）。"""
        all_rows, categories = [], set()
        for outcome in outcomes:
            rows = outcome.rows or []
            if not rows:
                continue
            scenario = (rows[0].get("scenario")
                        or (outcome.workload or {}).get("workload", {})
                        .get("cfg", {}).get("scenario") or "")
            categories.add(scenario)
            if scenario == "pipeline":
                all_rows.extend(
                    [r for r in rows if r.get("instance") == "TOTAL"])
            else:
                all_rows.extend(rows)
        _impl._write_detail_csv(ctx["ts_dir"], categories, all_rows)

        flags = _impl.Flags(dict(ctx.get("flags") or {},
                                 deploy=ctx.get("deploy")))
        if not getattr(flags, "no_report", False):
            ov = _impl._render_run_overview(
                ctx["ts_dir"], ctx.get("deploy") or "")
            if ov:
                log("[report] overview -> {}".format(
                    os.path.relpath(ov, _impl.ROOT)))
        if getattr(flags, "png", False):
            log_dir = os.path.join(ctx["ts_dir"], "logs")
            has_logs = bool(glob.glob(os.path.join(
                log_dir, "**", "*.log"), recursive=True))
            has_samples = bool(glob.glob(os.path.join(
                log_dir, "**", "*.samples.csv"), recursive=True))
            if has_logs or has_samples:
                _impl._run_legacy_plots(log_dir)

    def cleanup_intermediates(self, ctx, failed):
        """报表验证后清理成功 workload 的中间产物；失败者保留。"""
        _impl._cleanup_run_intermediates(
            ctx["ts_dir"], list(failed or []),
            _impl.Flags(ctx.get("flags") or {}))

    def rebuild(self, ts, run_specs):
        """--rebuild-report：从已有运行的本地产物重建报表与 CSV。"""
        from moonperf.report import rebuild as _rebuild
        return _rebuild.rebuild_reports(
            ts, _impl.Flags((run_specs or {}).get("flags") or {}))
