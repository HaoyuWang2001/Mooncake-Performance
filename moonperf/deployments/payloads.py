"""部署维度 · 节点侧脚本清单与 trace 阶段树负载（两种部署共用）。"""
import os

from moonperf.core import paths as core_paths

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
SCRIPTS_DIR = os.path.join(ROOT, "scripts")

# configmap 下发清单（env.sh 现场生成，src=None）
CONFIGMAP_FILES = [
    ("run_benchmark_basic.sh", SCRIPTS_DIR),
    ("run_benchmark_pipeline.sh", SCRIPTS_DIR),
    ("run_kvtest.sh", SCRIPTS_DIR),
    ("mooncake_benchmark_client.py", SCRIPTS_DIR),
    ("bench_etcd.py", SCRIPTS_DIR),
    ("logstats.py", SCRIPTS_DIR),
    ("quantiles.py", SCRIPTS_DIR),
    ("tracestats.py", SCRIPTS_DIR),
    ("remove_service.py", SCRIPTS_DIR),
    ("env.sh", None),
]

# ssh 分发清单（与 legacy 一致：不含 remove_service.py）
SSH_FILES = [
    ("env.sh", None),
    ("run_benchmark_basic.sh", SCRIPTS_DIR),
    ("run_benchmark_pipeline.sh", SCRIPTS_DIR),
    ("run_kvtest.sh", SCRIPTS_DIR),
    ("mooncake_benchmark_client.py", SCRIPTS_DIR),
    ("bench_etcd.py", SCRIPTS_DIR),
    ("logstats.py", SCRIPTS_DIR),
    ("quantiles.py", SCRIPTS_DIR),
    ("tracestats.py", SCRIPTS_DIR),
]


def env_mooncake_path():
    """可选手调面板（存在才随包下发）。

    workspace 模式取用户副本，旧布局取仓库模板；见
    ``core.paths.env_mooncake_path``。返回值可能不存在，调用方跳过。
    """
    return core_paths.env_mooncake_path()


def trace_tree_payload():
    """trace 阶段树：configmap 键不允许子目录，平铺进 scripts/。

    目录缺失直接 RuntimeError——漏发必然导致 pod/节点内 map 全部失败。
    """
    tree_dir = os.path.join(ROOT, "configs", "_trace_trees")
    if not os.path.isdir(tree_dir):
        raise RuntimeError("trace tree dir missing: %s" % tree_dir)
    files = [("trace_trees.py", SCRIPTS_DIR)]
    for fname in sorted(os.listdir(tree_dir)):
        if fname.endswith(".json"):
            files.append((fname, tree_dir))
    return tree_dir, files
