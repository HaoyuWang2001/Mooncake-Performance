"""部署维度 · env.sh 生成（ssh 按节点、k8s 共享并按容器迟绑定）。"""

ENV_GROUPS = [
    ("MC_", "mooncake runtime: read IN-PROCESS by the C++ SDK (MC_ prefix); "
             "MC_YLT_LOG_PATH is injected per-client by the runner (inline wins)"),
    ("MOONCAKE_", "mooncake legacy identity env: read IN-PROCESS by the "
                  "store/TENT SDK (MOONCAKE_ prefix)"),
    ("SETUP_", "setup params: read by mooncake_benchmark_client.py and passed "
               "to store.setup() explicitly (SETUP_ prefix)"),
    ("BENCH_", "benchmark logic: repo-only, NOT read by the Mooncake process "
               "(BENCH_ prefix)"),
    ("ORCH_", "orchestrator / runner transport (ORCH_ prefix)"),
]


def _ub_probe_lines():
    """Shell 片段：从 urma_admin 解析 SETUP_UB_DEVICE（auto 模式）。"""
    return [
        "# ===== ub device auto-discovery (urma_admin) =====",
        "if command -v urma_admin >/dev/null 2>&1; then",
        "    SETUP_UB_DEVICE=$(urma_admin show "
        "| awk '$1 ~ /^[0-9]+$/ && $2 ~ /^bonding_dev_/ {print $2; exit}')",
        "    if [ -z \"$SETUP_UB_DEVICE\" ]; then",
        "        echo \"[ERROR] No bonding_dev_* URMA device found\" >&2",
        "        exit 1",
        "    fi",
        "    export SETUP_UB_DEVICE",
        "else",
        "    echo \"[ERROR] urma_admin command not found\" >&2",
        "    exit 1",
        "fi",
        "",
    ]


def build_env_content(scenario_params, cluster_session, fabric_ip,
                      exclude_cpus=""):
    """每节点 env.sh：分组导出；手调项在 env.mooncake.sh（后 source，同名覆盖）。"""
    session = dict(cluster_session)
    session["SETUP_FABRIC_IP"] = fabric_ip
    # 同节点所有客户端进程都必须绑节点 fabric IP，否则 store 连接卡死
    session["MC_TCP_BIND_ADDRESS"] = fabric_ip
    # TENT 从 MOONCAKE_LOCAL_HOSTNAME 读 rpc_server_hostname
    session["MOONCAKE_LOCAL_HOSTNAME"] = fabric_ip
    if exclude_cpus:
        session["BENCH_EXCLUDE_CPUS"] = exclude_cpus
    merged = dict(scenario_params)
    merged.update(session)
    lines = ["#!/usr/bin/env bash", "",
             "# generated — do not edit; hand-tuning belongs in",
             "# env.mooncake.sh (sourced after this file; same-name vars win).",
             ""]
    consumed = set()
    for prefix, title in ENV_GROUPS:
        keys = sorted(k for k in merged if k.startswith(prefix) and merged[k])
        if not keys:
            continue
        consumed.update(keys)
        lines.append("# ===== {} =====".format(title))
        for k in keys:
            lines.append('export {}="{}"'.format(k, merged[k]))
        lines.append("")
    rest = sorted(k for k in merged if k not in consumed and merged[k])
    if rest:
        lines.append("# ===== unclassified =====")
        for k in rest:
            lines.append('export {}="{}"'.format(k, merged[k]))
        lines.append("")
    if str(merged.get("SETUP_PROTOCOL", "")).lower() == "ub" \
            and not merged.get("SETUP_UB_DEVICE"):
        lines.extend(_ub_probe_lines())
    return "\n".join(lines) + "\n"


def build_k8s_env_content(scenario_params, cluster_session):
    """k8s 共享 env.sh：per-pod 值在容器内迟绑定（$POD_IP / urma_admin 探测）。"""
    session = dict(cluster_session)
    protocol = (dict(scenario_params).get("SETUP_PROTOCOL", "")
                or session.get("SETUP_PROTOCOL", ""))
    merged = dict(scenario_params)
    merged.update(session)
    merged["SETUP_FABRIC_IP"] = "$POD_IP"
    merged["MC_TCP_BIND_ADDRESS"] = "$POD_IP"
    merged["MOONCAKE_LOCAL_HOSTNAME"] = "$POD_IP"
    merged.pop("BENCH_EXCLUDE_CPUS", None)
    merged.pop("ORCH_CPU_SHARD", None)
    lines = ["#!/usr/bin/env bash", "",
             "# generated (k8s flavor, shared across pods) — per-pod values",
             "# resolve in-container via $POD_IP and the urma_admin probe.",
             ""]
    consumed = set()
    for prefix, title in ENV_GROUPS:
        keys = sorted(k for k in merged if k.startswith(prefix) and merged[k])
        if not keys:
            continue
        consumed.update(keys)
        lines.append("# ===== {} =====".format(title))
        for k in keys:
            lines.append('export {}="{}"'.format(k, merged[k]))
        lines.append("")
    rest = sorted(k for k in merged if k not in consumed and merged[k])
    if rest:
        lines.append("# ===== unclassified =====")
        for k in rest:
            lines.append('export {}="{}"'.format(k, merged[k]))
        lines.append("")
    if protocol == "ub" and not merged.get("SETUP_UB_DEVICE"):
        lines.extend(_ub_probe_lines())
    return "\n".join(lines) + "\n"
