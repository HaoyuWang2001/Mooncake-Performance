"""E2E 镜像策略：唯一允许 ``<name>:latest``。

构建流水线只保证 ``latest`` 指向最新构建；带日期的 tag 会把测试钉在旧镜像
（事故 20261203：E2E 读运行中 pod 的旧 tag，集群与 bench client 停留在
11-26 构建，而节点上的 ``latest`` 已是 12-03）。因此：

* 镜像的**唯一来源** = 沙箱 ``configs/_k8s/cluster.json`` 的 ``k8s.image``；
* tag 不是 ``latest``（或为空 / stub）一律**硬失败**，不静默回退、不自动改写；
* 集群重启与 bench client 都消费同一个返回值，保证同镜像。
"""
import json
import os

LATEST_TAG = "latest"

#: lab 沙箱的部署配置（E2E 运行时 cwd 就是这里，但仍显式固定路径）
DEFAULT_CLUSTER = os.path.expanduser(
    "~/Mooncake-Sandbox/mp/configs/_k8s/cluster.json")

#: 每个 run 冻结的配置快照（bench 实际消费的那份）
SNAPSHOT_CLUSTER = os.path.join("snapshot", "files", "configs", "_k8s",
                                "cluster.json")


def latest_image(img):
    """校验并返回 ``<name>:latest``；任何其他形态抛 RuntimeError。"""
    img = (img or "").strip()
    name, sep, tag = img.rpartition(":")
    if not sep or not name or not tag:
        raise RuntimeError(
            "镜像必须写成 <name>:latest，当前 {!r}".format(img))
    if "stub" in name.lower() or "stub" in tag.lower():
        raise RuntimeError("E2E 拒绝 stub 镜像：{}".format(img))
    if tag != LATEST_TAG:
        raise RuntimeError(
            "E2E 必须使用 :latest（构建流水线只保证 latest 指向最新），"
            "当前是 {}；请把 cluster.json k8s.image 改为 {}:latest".format(
                img, name))
    return name + ":" + LATEST_TAG


def _cluster_cfg(cluster_path):
    path = cluster_path or DEFAULT_CLUSTER
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as exc:
        raise RuntimeError("无法读取 E2E 部署配置 {}: {}".format(path, exc))


def target_image(cluster_path=None):
    """从部署配置读取 E2E 目标镜像（必须是 ``<name>:latest``）。"""
    return latest_image((_cluster_cfg(cluster_path).get("k8s") or {}).get("image"))


def controller_info(cluster_path=None):
    """E2E 的 k8s controller：(ip, ssh_key)。E2E 的一切 ssh 都走这里。"""
    ctl = _cluster_cfg(cluster_path).get("controller") or {}
    ip = os.environ.get("MC_E2E_CONTROLLER") or ctl.get("ip")
    if not ip:
        raise RuntimeError("E2E 部署配置缺 controller.ip")
    key = (os.environ.get("MC_E2E_SSH_KEY") or ctl.get("ssh_key")
           or os.path.expanduser(
               "~/Mooncake-Sandbox/lab/dev-vm/ssh/id_ed25519"))
    return ip, key


def snapshot_image(ts_dir):
    """bench 本次实际使用的镜像：run 目录里冻结的 cluster 快照。

    不读 benchmark.log：k8s 启动摘要早于 detail log 打开，只进 WebUI 控制台
    日志，不在 benchmark.log 里（20261203 首跑因此误报）。"""
    path = os.path.join(ts_dir, SNAPSHOT_CLUSTER)
    cfg = _cluster_cfg(path)
    return latest_image((cfg.get("k8s") or {}).get("image"))
