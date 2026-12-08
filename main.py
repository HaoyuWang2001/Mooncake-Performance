#!/usr/bin/env python3
"""流程编排层入口（B 的一部分）。

CLI 与 benchmark.py 严格对齐（由 A 层 load_run_specs 解析）。
职责：装配 → 模式分派（rebuild / 独立 clean-up / 运行）→ 退出码。

进入 run() 之后只有真正的运行流程；rebuild 与独立 clean-up 在入口分派。
"""
import sys

from moonperf.config import ConfigError, load_run_specs
from moonperf.orchestration import lifecycle, prerun, run
from moonperf.orchestration.lifecycle import StopRequested
from moonperf.report.interface import Reporter


def main(argv=None) -> int:
    run_specs = load_run_specs(argv)              # A：唯一信息输入
    flags = run_specs["flags"]
    lifecycle.register_signal_handlers()          # Ctrl+C / SIGTERM → 停止请求

    if flags["rebuild_report"]:                   # 模式：rebuild
        return Reporter().rebuild(flags["rebuild_report"], run_specs)
    if not run_specs["specs"]:                    # 模式：独立 clean-up
        ctx = prerun.pre_run(run_specs)
        lifecycle.cleanup_cluster(ctx)
        return 0

    result = run(run_specs)                       # 模式：运行（含 dry-run）
    return 1 if result["failed"] else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except StopRequested:
        sys.exit(130)                             # B 已自行收场
    except ConfigError as exc:
        sys.exit("[ERROR] {}".format(exc))
