"""包内实现 · A 层唯一公共入口：argv + 配置文件原始内容 → 冻结 RunSpec。

``load_run_specs(argv)`` 的返回字典是编排层唯一的配置信息来源：

- ``flags``    argparse 全部 dest 的无损快照（``deploy``/``deploy_dir`` 等
               派生键在内；键集固定、可机械还原为命名空间）；
- ``channels`` 部署三件套原文（cluster/global/profile；rebuild 模式全 None）；
- ``deploy``   部署显式轴（ssh | k8s）；
- ``specs``    每个 workload 一个自足 RunSpec（engine/scenario/deploy +
               workload{name,path,cfg} + 共享区引用）。

继承根在调用时解析：环境变量 ``MC_CONFIGS_INHERIT_ROOT``（local/示例的框架
快照根）与 ``MC_CONFIGS_USERS_ROOT``（用户快照根）优先；两个都未设置时用活根
（local 用 ``configs/`` 链；workspace 用户命名空间
``workspace/hub/users/<工号>/<engine>/<scenario>/`` 只叠用户自己的同级链，见
``_workload``）。运行期事件（STOP/时钟）与下游执行结果不属于本契约。
"""
import os

from moonperf.config import _cli, _workload
from moonperf.config._identity import ConfigError
from utils import load_json


def _workload_name(path):
    return os.path.splitext(os.path.basename(path))[0]


def _load_channel(path, what):
    try:
        return load_json(path)
    except (OSError, ValueError) as exc:
        raise ConfigError("{} config unreadable: {} ({})".format(
            what, path, exc))


def load_run_specs(argv=None):
    """argv（默认 ``sys.argv[1:]``）→ 冻结的 run 契约字典。

    输入只有两路：``argv`` 与继承根环境变量（``MC_CONFIGS_INHERIT_ROOT`` /
    ``MC_CONFIGS_USERS_ROOT``）；配置错误一律 ``ConfigError``。
    """
    args, cfg_paths = _cli._parse(argv)
    flags = dict(vars(args))
    rebuild = bool(getattr(args, "rebuild_report", None))
    channels = {"cluster": None, "global": None, "profile": None}
    if not rebuild:
        channels["cluster"] = _load_channel(args.cluster, "cluster")
        channels["global"] = _load_channel(args.global_cfg, "global")
        if args.profile:
            channels["profile"] = _load_channel(args.profile, "profile")
    specs = []
    for path in cfg_paths:
        cfg = _workload._load(path, engine=getattr(args, "engine", None))
        # 配置来源（报表命名/effective cfg 归档用；legacy 同款元数据）
        cfg.setdefault("__cfg_path__", path)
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
