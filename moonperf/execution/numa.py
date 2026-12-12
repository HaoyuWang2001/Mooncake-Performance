"""C 层 · NUMA 绑定：每进程 (NUMA 节点, CPU 列表) 与 numactl 前缀。

- 直连节点（非容器）：探测 numactl / 拓扑，按进程序号轮转 NUMA 节点，
  CPU 池扣 reserved cores 后按 cpu_shard 切片；
- 容器（节点带 _pod）：不在编排器侧 numactl，允许配置显式 NUMA 节点
  （KVTEST_NUMA_NODE 前缀），策略与 benchmark.py 现役实现一致。
"""
import posixpath

from utils import log


def resolve_policy(cfg, globals_cfg):
    """numa_membind / numa_strict（case 显式 > global > 默认）。"""
    def pick(key, default):
        v = cfg.get(key)
        if v is None:
            v = globals_cfg.get(key)
        return default if v is None else str(v).lower()

    membind = pick("numa_membind", "membind")
    if membind not in ("membind", "preferred", "off"):
        raise RuntimeError(
            "numa_membind must be membind|preferred|off (got {!r})".format(
                membind))
    strict = pick("numa_strict", "false")
    if strict not in ("true", "false"):
        raise RuntimeError(
            "numa_strict must be true|false (got {!r})".format(strict))
    return membind, strict == "true"


def node_exclude(cluster, node):
    """节点级 exclude_cpus 覆盖集群级（与 env.sh 同规则）。"""
    return node.get("exclude_cpus", "") or cluster.get("exclude_cpus", "") or ""


def parse_cpu_list(spec):
    """'0-3,7' -> set[int]（客户端解析器的编排器侧副本）。"""
    cpus = set()
    for part in str(spec).split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            lo, hi = int(lo), int(hi)
            if lo < 0 or hi < lo:
                raise ValueError("invalid cpu range: {}".format(part))
            cpus.update(range(lo, hi + 1))
        else:
            cpus.add(int(part))
    return cpus


def fmt_cpu_list(cpus):
    """set[int] -> 紧凑 '0-3,7'。"""
    out = []
    first = prev = None
    for c in sorted(cpus):
        if first is None:
            first = prev = c
            continue
        if c == prev + 1:
            prev = c
            continue
        out.append(str(first) if first == prev else "{}-{}".format(first, prev))
        first = prev = c
    if first is not None:
        out.append(str(first) if first == prev else "{}-{}".format(first, prev))
    return ",".join(out)


def binding_spec(pool_str, exclude_str, shard, shard_index):
    """单进程 CPU 列表：池扣 exclude，按 shard_index 切片（shard=0 整池）。"""
    pool = parse_cpu_list(pool_str)
    if exclude_str:
        pool -= parse_cpu_list(exclude_str)
    if not pool:
        raise RuntimeError(
            "cpu binding pool is empty on this NUMA node "
            "(exclude_cpus={!r} removed everything)".format(exclude_str))
    if shard > 0:
        if shard > len(pool):
            raise RuntimeError(
                "cpu_shard {} > available cores {} on this NUMA node".format(
                    shard, len(pool)))
        pool = sorted(pool)
        start = (shard_index * shard) % len(pool)
        end = start + shard
        sel = (pool[start:end] if end <= len(pool)
               else pool[start:] + pool[:end - len(pool)])
        return fmt_cpu_list(set(sel))
    return fmt_cpu_list(pool)


def launch_prefix(membind_mode, numa_node, cpu_list):
    """numactl 前缀（直连进程）。"""
    prefix = "numactl --physcpubind={}".format(cpu_list)
    if membind_mode == "membind":
        return prefix + " --membind={}".format(numa_node)
    if membind_mode == "preferred":
        return prefix + " --preferred={}".format(numa_node)
    return prefix


def explicit_k8s_node(cfg, entry, role):
    """kvtest.numa_bindings：容器内显式 NUMA 节点（None=不绑定）。"""
    bindings = (cfg.get("kvtest", {}) or {}).get("numa_bindings")
    if bindings is None:
        return None
    if role not in ("writer", "reader"):
        raise RuntimeError(
            "kvtest.numa_bindings only supports split writer/reader roles")
    if not isinstance(bindings, list):
        raise RuntimeError("kvtest.numa_bindings must be a list")
    local = int(entry.get("local", -1))
    if local < 0 or local >= len(bindings):
        raise RuntimeError(
            "kvtest.numa_bindings has no mapping for client local {}".format(
                local))
    binding = bindings[local]
    if isinstance(binding, dict):
        if role not in binding:
            raise RuntimeError(
                "kvtest.numa_bindings[{}] must define {}".format(
                    local, role))
        node = binding[role]
    else:
        node = binding
    if isinstance(node, bool) or not isinstance(node, int) or node < 0:
        raise RuntimeError(
            "kvtest.numa_bindings[{}].{} must be a non-negative integer"
            .format(local, role))
    return node


class Binder:
    """run 级 NUMA 状态：每节点探测一次，进程序号轮转节点/分片。"""

    def __init__(self, ctx, cfg, globals_cfg, deploy):
        self.ctx = ctx
        self.cfg = cfg or {}
        self.globals = globals_cfg or {}
        self.deploy = deploy
        self.membind, self.strict = resolve_policy(self.cfg, self.globals)
        self.cpu_shard = int(self.cfg.get("cpu_shard", 0) or 0)
        enabled = self.cfg.get("numa_bind")
        if enabled is None:
            enabled = self.globals.get("numa_bind")
        self.enabled = True if enabled is None else bool(enabled)
        if self.cpu_shard > 0:
            self.enabled = True
        self._topo = {}
        self._numactl = {}
        self._counter = {}
        self._shard = {}

    def _probe(self, worker):
        """(node_count, topo, numactl_ok)；每节点一次。"""
        if worker in self._topo:
            return self._topo[worker], self._numactl[worker]
        cluster = self.ctx.get("cluster") or {}
        node = (cluster.get("nodes") or {}).get(worker) or {}
        out = self.deploy.exec(
            self.ctx, worker,
            "command -v numactl >/dev/null 2>&1 && echo OK || echo MISSING")
        numactl_ok = str(out or "").strip() == "OK"
        topo = {}
        if self.cpu_shard > 0 or self.enabled:
            raw = self.deploy.exec(
                self.ctx, worker,
                "for d in /sys/devices/system/node/node[0-9]*; do "
                "echo \"$(basename \"$d\") $(cat \"$d/cpulist\")\"; done")
            for line in str(raw or "").splitlines():
                parts = line.split(None, 1)
                if len(parts) != 2 or not parts[0].startswith("node"):
                    continue
                try:
                    idx = int(parts[0][4:])
                    parse_cpu_list(parts[1])
                except ValueError:
                    continue
                topo[idx] = parts[1].strip()
            if not topo:
                raise RuntimeError(
                    "numa_bind: failed to probe NUMA topology on {} "
                    "(got {!r})".format(worker, raw))
        self._topo[worker] = topo
        self._numactl[worker] = numactl_ok
        return topo, numactl_ok

    def bind(self, worker):
        """(launch_prefix, cpu_affinity, numa_node)；不绑定返回空串/None。"""
        if self.ctx.get("dry_run") or not self.enabled:
            return "", "", None
        cluster = self.ctx.get("cluster") or {}
        node = (cluster.get("nodes") or {}).get(worker) or {}
        if node.get("_pod"):
            return "", "", None                    # 容器：调用方按显式映射处理
        topo, numactl_ok = self._probe(worker)
        if not numactl_ok:
            if self.strict:
                raise RuntimeError(
                    "numa_bind requires numactl on node {} "
                    "(numa_strict=true)".format(worker))
            log("[WARN] numactl missing on {} -> cpu-only binding, no membind "
                "(set numa_strict=true to make this fatal)".format(worker))
        count = len(topo)
        nn = self._counter.get(worker, 0) % count
        self._counter[worker] = self._counter.get(worker, 0) + 1
        idx = 0
        if self.cpu_shard > 0:
            key = (worker, nn)
            idx = self._shard.get(key, 0)
            self._shard[key] = idx + 1
        cpus = binding_spec(topo[nn], node_exclude(cluster, node),
                            self.cpu_shard, idx)
        prefix = ""
        if numactl_ok:
            prefix = launch_prefix(self.membind, nn, cpus) + " "
        return prefix, cpus, nn
