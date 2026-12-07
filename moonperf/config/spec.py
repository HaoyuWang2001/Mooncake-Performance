"""A 层 · RunSpec：argv + 全部配置文件的原始内容 → 唯一冻结契约。

``load_run_specs(argv)`` 的返回字典是编排层唯一的配置信息来源：

- ``flags``    argparse 全部 dest 的无损快照（``SimpleNamespace(**flags)``
               可机械重建旧命名空间；键集与 dest 逐键一致）；
- ``channels`` 部署三件套原文（cluster/global/profile；rebuild 模式全 None）；
- ``deploy``   部署显式轴（ssh | k8s）；
- ``specs``    每个 workload 一个自足 RunSpec（engine/scenario/deploy +
               workload{name,path,cfg} + 共享区引用）。

运行期事件（STOP/时钟）与 C/D 的执行结果不属于本契约。
"""
import os

from moonperf.config import cli, workload
from utils import load_json


def _workload_name(path):
    return os.path.splitext(os.path.basename(path))[0]


def load_run_specs(argv=None, configs_root=None):
    """argv（默认 sys.argv[1:]）→ 冻结的 run 契约字典。

    ``configs_root`` 仅用于嵌入/测试：覆盖 ``_configs.json`` 继承链的根
    （生产环境永远是仓库 ``configs/``，或快照运行时的 ``MC_CONFIGS_INHERIT_ROOT``）。
    """
    args, cfg_paths = cli.parse_arguments(argv)
    flags = dict(vars(args))
    rebuild = bool(getattr(args, "rebuild_report", None))
    channels = {"cluster": None, "global": None, "profile": None}
    if not rebuild:
        channels["cluster"] = load_json(args.cluster)
        channels["global"] = load_json(args.global_cfg)
        if args.profile:
            channels["profile"] = load_json(args.profile)
    specs = []
    for path in cfg_paths:
        cfg = workload.load_scenario_config(
            path, configs_root=configs_root,
            engine=getattr(args, "engine", None))
        specs.append({
            "engine": cfg["engine"],
            "scenario": cfg["scenario"],
            "deploy": args.deploy,
            "workload": {"name": _workload_name(path), "path": path,
                         "cfg": cfg},
            "cluster": channels["cluster"],
            "global": channels["global"],
            "profile": channels["profile"],
            "flags": flags,
        })
    return {"flags": flags, "channels": channels, "deploy": args.deploy,
            "specs": specs}
