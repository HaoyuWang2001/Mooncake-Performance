"""包内实现 · CLI 解析与入口校验。

``_parse(argv)``：argparse 全量选项、组合校验（--ssh/--k8s 互斥、png 依赖）、
deploy 显式轴派生、部署通道缺省与存在性检查、``--config``/``--config-dir``
的路径收集（目录先于文件）。

所有错误统一抛 ``ConfigError``（不退出进程、不打印 usage）；进程退出由入口
脚本负责。
"""
import argparse
import os

from moonperf.config import _identity
from moonperf.config import _workload
from moonperf.core import paths as _core_paths


class _Parser(argparse.ArgumentParser):
    """usage 错误 -> ConfigError（不做进程退出）。"""

    def error(self, message):
        raise _identity.ConfigError(message)


def _parse(argv=None):
    """Parse CLI args, validate combinations, and collect config paths.

    Returns (args, cfg_paths); 错误一律 ``ConfigError``。
    """
    parser = _Parser(description="Mooncake benchmark orchestrator (runs locally)")
    parser.add_argument("--ssh", action="store_true",
                        help="run against bare-metal nodes via ssh (default when "
                             "neither --ssh nor --k8s is given; deployment configs "
                             "default to configs/_ssh/)")
    parser.add_argument("--k8s", action="store_true",
                        help="run against k8s pods (kubectl transport; deployment "
                             "configs default to configs/_k8s/). basic: one pod "
                             "per config; pipeline/kvtest: role Deployments "
                             "spread across all Ready nodes (kvtest split mode "
                             "runs one writer + one reader per client pod)")
    parser.add_argument("--engine", choices=_identity.ENGINE_NAMES,
                        default=None,
                        help="engine implementation (python|kvtest); required "
                             "unless the config pins \"engine\", and it must "
                             "agree with that pin")
    parser.add_argument("--cluster", default=None,
                        help="path to cluster json (default: configs/_ssh/cluster.json "
                             "or configs/_k8s/cluster.json per mode)")
    parser.add_argument("--global", dest="global_cfg", default=None,
                        help="path to global hyper json (default: configs/_ssh/global.json "
                             "or configs/_k8s/global.json per mode)")
    parser.add_argument("--monitor-mem", choices=("on", "off"), default=None,
                        help="override profile.json mem monitor (on|off); "
                             "the WebUI always sends it (default off)")
    parser.add_argument("--monitor-urma", choices=("on", "off"), default=None,
                        help="override profile.json URMA-port monitor "
                             "(on|off); the WebUI always sends it (default off)")
    parser.add_argument("--profile", default=None,
                        help="profile json (default: <mode-dir>/profile.json; "
                             "must exist together with cluster/global)")
    parser.add_argument("--config", "-f", default=None,
                        help="scenario config json(s), comma-separated multi values; "
                             "resolved as given (relative to CWD or absolute; NOT "
                             "relative to configs/), e.g. "
                             "configs/pipeline/demo/simple_recall.json or /path/to/cfg.json")
    parser.add_argument("--config-dir", default=None,
                        help="run every scenario config under this directory, "
                             "RECURSIVELY (e.g. configs/basic runs everything under it "
                             "including demo/; _-prefixed fragments always skipped); "
                             "comma-separated multi values; config-dir entries run "
                             "BEFORE --config files")
    # Internal orchestration hook used by the WebUI rank+recall launcher.
    # Keeping it out of --help avoids presenting an implementation detail as
    # a normal benchmark knob.
    parser.add_argument("--result-dir", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--parallel-ready-dir", default=None,
                        help=argparse.SUPPRESS)
    parser.add_argument("--parallel-ready-role", choices=("rank", "recall"),
                        default=None, help=argparse.SUPPRESS)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verbose", "-v", action="store_true",
                        help="verbose logging (upload paths, per-file pulls, "
                             "kubectl commands, pod details)")
    parser.add_argument("--stop-file", default=None,
                        help="cooperative stop flag file (WebUI stop); a "
                             "SIGINT/SIGTERM/SIGBREAK also requests stop")
    parser.add_argument("--no-warmup", action="store_true")
    parser.add_argument("--no-report", action="store_true",
                        help="skip the HTML reports of this run (per-unit "
                             "report.html + the run-level overview.html); "
                             "independent of plotting")
    parser.add_argument("--png", action="store_true",
                        help="generate the legacy PNG plots (plot_latency.py); "
                             "plotting is off by default and --png requires "
                             "--pull-raw-logs (the plots read raw client logs)")
    parser.add_argument("--pull-raw-logs", action="store_true",
                        help="pull the raw client logs back (default: only the "
                             "compact *.stats.json produced by remote logstats)")
    parser.add_argument("--keep-intermediates", action="store_true",
                        help="keep the pulled/mapped intermediates (*.stats.json,"
                             " raw *.log/*.glog, kvtest samples/summary) after "
                             "a successful report; default: remove them "
                             "(report/ and profiling/ are always kept). "
                             "env: MC_KEEP_INTERMEDIATES=1")
    parser.add_argument("--rebuild-report", default=None, metavar="TS",
                        help="rebuild the reports for an existing LOCAL run "
                             "from its timestamp directory name (e.g. "
                             "20261110-1308, NOT outputs/<ts>): merges the "
                             "local stats and/or raw logs and re-renders "
                             "report.html + overview.html, and regenerates "
                             "the per-config CSVs + benchmark_detail.csv "
                             "from the same local products (remote map is "
                             "NOT re-run; pull raw logs first if stats are "
                             "absent). Combined rank+recall parents rebuild "
                             "every child run and the parent overview")
    parser.add_argument("--protocol", default=None, choices=["tcp", "rdma", "ub"],
                        help="override protocol (tcp/rdma/ub); highest priority, "
                             "overrides the JSON config value")
    parser.add_argument("--clean-up", action="store_true",
                        help="remove the remote test directory on every node in "
                             "cluster.json. Standalone: only cleanup and exit. "
                             "Combined with --config/--config-dir: cleanup after the run.")
    args = parser.parse_args(argv)
    if args.ssh and args.k8s:
        raise _identity.ConfigError("--ssh and --k8s are mutually exclusive")
    if args.png and not args.pull_raw_logs:
        parser.error("开启 png 必须开启 pull-raw-logs（PNG 绘图需要原始客户端"
                     "日志）")
    # deployment config dir per mode (default --ssh for backward compat);
    # explicit --cluster/--global/--profile always win over the mode defaults
    args.deploy = "k8s" if args.k8s else "ssh"
    channel = "_k8s" if args.k8s else "_ssh"
    # 状态机：workspace/.user（或 MC_USER）存在 = 严格 workspace 模式，部署三件套
    # 从 hub 用户家目录 `users/<工号>/<channel>/` 取，缺失硬报错、不回落到
    # configs/；不存在 = 原行为。
    try:
        workspace_user = _core_paths.workspace_user()
    except ValueError as exc:
        raise _identity.ConfigError(str(exc))
    if workspace_user is None:
        args.deploy_dir = os.path.join(_workload.CONFIGS_DIR, channel)
    else:
        home = _core_paths.user_config_home(workspace_user)
        args.deploy_dir = os.path.join(home, channel)
    if args.cluster is None:
        args.cluster = os.path.join(args.deploy_dir, "cluster.json")
    if args.global_cfg is None:
        args.global_cfg = os.path.join(args.deploy_dir, "global.json")
    standalone_cleanup = bool(
        args.clean_up and not (args.config or args.config_dir))
    if args.profile is None and not standalone_cleanup \
            and not args.rebuild_report:
        args.profile = os.path.join(args.deploy_dir, "profile.json")
    if args.rebuild_report:
        # --rebuild-report is purely local: cluster/global/profile existence
        # is irrelevant (the CSV cluster context is discovered from the
        # run's own products/snapshot; CLI paths are only a last resort)
        required = []
    else:
        required = [("cluster", args.cluster), ("global", args.global_cfg)]
        if args.profile is not None or not standalone_cleanup:
            required.append(("profile", args.profile))
    for name, path in required:
        if not os.path.exists(path):
            example = os.path.join(args.deploy_dir, name + ".example.json")
            target = os.path.join(args.deploy_dir, name + ".json")
            if workspace_user is not None:
                # workspace 严格模式：模板仍在仓库里，不跨根读取用户配置
                example = os.path.join(_workload.CONFIGS_DIR, channel,
                                       name + ".example.json")
                raise _identity.ConfigError(
                    "{} config not found in user namespace: {}\n"
                    "       copy {} to {} and edit it first (or run "
                    "`mc-config init` / `mc-config sync`).".format(
                        name, path, example, target))
            raise _identity.ConfigError(
                "{} config not found: {}\n"
                "       copy {} to {} and edit it first.".format(
                    name, path, example, target))
    # selectors accept comma-separated multi values and MAY coexist:
    # --config-dir entries are expanded (recursively) first, --config files
    # follow in the given order
    cfg_paths = []
    for raw in [x.strip() for x in (args.config_dir or "").split(",")
                if x.strip()]:
        # `@工号/<路径>` 先展开为中心仓内路径，其余值原样按 CWD/绝对路径解析
        d = _workload.expand_user_ref(raw)
        # --config-dir always scans recursively; "_"-prefixed shared-defaults
        # fragments are the only exclusion (demo/ is a plain directory and
        # is included like any other)
        if not os.path.isdir(d):
            hint = ("" if d == raw
                    else " (resolved from {}; run `mc-config sync`)"
                    .format(raw))
            raise _identity.ConfigError(
                "config dir not found: {}{}".format(d, hint))
        found = _workload._collect(d)
        if not found:
            raise _identity.ConfigError(
                "no config json found under {}".format(d))
        cfg_paths.extend(found)
    for raw in [x.strip() for x in (args.config or "").split(",")
                if x.strip()]:
        # --config values are resolved verbatim (relative to CWD or absolute);
        # they are NOT joined with CONFIGS_DIR, so external paths work.
        # `@工号/<路径>` 是显式共享引用，指向中心仓 clone。
        p = _workload.expand_user_ref(raw)
        if not os.path.exists(p):
            hint = ("" if p == raw
                    else " (resolved from {}; run `mc-config sync`)"
                    .format(raw))
            raise _identity.ConfigError(
                "config not found: {}{}".format(p, hint))
        cfg_paths.append(p)
    if not cfg_paths and not args.clean_up and not args.rebuild_report:
        raise _identity.ConfigError(
            "provide --config and/or --config-dir (comma-separated multi "
            "values allowed), or --clean-up for a standalone cluster cleanup")
    return args, cfg_paths
