"""A 层输入夹具：合成 configs 树、通道三件套、argv 工厂。

与仓库真实配置解耦：树的内容由测试全权决定，测的是继承语义不是数据。
"""
import json
import os


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    return path


# 合成树合并后（python/basic/demo/leaf.json）的精确期望：
# 祖先钉身份、给默认；叶子声明负载、做覆盖；列表整体替换。
TREE_EXPECTED = {
    "protocol": "ub",
    "list": ["leaf"],
    "defaults": {"a": 1, "b": 2, "c": 3, "d": 4,
                 "deep": {"x": 1, "y": 2, "z": 4}},
    "root_only": True,
    "engine": "python",
    "scenario": "basic",
}

# flags 的完整键集 = CLI 全量 dest（deploy/deploy_dir 为派生键）
FLAGS_KEYS = {
    "ssh", "k8s", "engine", "cluster", "global_cfg", "monitor_mem",
    "monitor_urma", "profile", "config", "config_dir", "result_dir",
    "parallel_ready_dir", "parallel_ready_role", "dry_run", "verbose",
    "stop_file", "no_warmup", "no_report", "png", "pull_raw_logs",
    "keep_intermediates", "rebuild_report", "protocol", "clean_up",
    "deploy", "deploy_dir",
}

CHANNELS = {
    "cluster": {"nodes": {"n1": {"ip": "10.0.0.1"}}, "_deploy": "ssh"},
    "global": {"store_total_size": "1GB"},
    "profile": {"monitor": {"mem": "off"}},
}


def make_tree(tmp_path, *, root_fragment=True):
    """构造合成 configs 树，返回各关键路径（root/叶子/通道目录）。"""
    root = os.path.join(str(tmp_path), "configs")
    if root_fragment:
        write_json(os.path.join(root, "_configs.json"), {
            "protocol": "tcp", "list": ["root"],
            "defaults": {"a": 1, "deep": {"x": 1}}, "root_only": True})
    write_json(os.path.join(root, "python", "_configs.json"), {
        "engine": "python", "protocol": "tcp-engine", "list": ["engine"],
        "defaults": {"b": 2, "deep": {"y": 2}}})
    write_json(os.path.join(root, "python", "basic", "_configs.json"), {
        "scenario": "basic", "list": ["scenario"], "defaults": {"c": 3}})
    basic_leaf = write_json(
        os.path.join(root, "python", "basic", "demo", "leaf.json"), {
            "protocol": "ub", "list": ["leaf"],
            "defaults": {"d": 4, "deep": {"z": 4}}})
    write_json(os.path.join(root, "python", "pipeline", "_configs.json"), {
        "scenario": "pipeline", "batch_size": 1})
    write_json(
        os.path.join(root, "python", "pipeline", "rank", "_configs.json"),
        {"work_mode": "rank", "batch_size": 2})
    pipeline_leaf = write_json(
        os.path.join(root, "python", "pipeline", "rank", "leaf.json"),
        {"work_mode": "pulse"})
    write_json(os.path.join(root, "kvtest", "_configs.json"),
               {"engine": "kvtest"})
    write_json(os.path.join(root, "kvtest", "basic", "_configs.json"),
               {"scenario": "basic"})
    kvtest_leaf = write_json(
        os.path.join(root, "kvtest", "basic", "smoke", "put.json"),
        {"operation": "put", "data_size": ["8KB"]})
    for name, payload in CHANNELS.items():
        write_json(os.path.join(root, "_ssh", name + ".json"), payload)
    return {"root": root, "basic_leaf": basic_leaf,
            "pipeline_leaf": pipeline_leaf, "kvtest_leaf": kvtest_leaf,
            "ssh_dir": os.path.join(root, "_ssh")}


def make_channels(tmp_path):
    """独立通道三件套参数（不依赖合成树）。"""
    base = os.path.join(str(tmp_path), "channels")
    paths = {}
    for name, payload in CHANNELS.items():
        paths[name] = write_json(os.path.join(base, name + ".json"), payload)
    return ["--cluster", paths["cluster"], "--global", paths["global"],
            "--profile", paths["profile"]]


def channel_args(root):
    """显式通道三件套参数（指向合成树内的 _ssh 文件）。"""
    ssh = os.path.join(root, "_ssh")
    return ["--cluster", os.path.join(ssh, "cluster.json"),
            "--global", os.path.join(ssh, "global.json"),
            "--profile", os.path.join(ssh, "profile.json")]


def argv(root, *, config=None, config_dir=None, deploy="--ssh", engine=None,
         extra=()):
    out = [deploy] + channel_args(root)
    if engine:
        out += ["--engine", engine]
    if config_dir:
        out += ["--config-dir", config_dir]
    if config:
        out += ["--config", config]
    out += list(extra)
    return out
