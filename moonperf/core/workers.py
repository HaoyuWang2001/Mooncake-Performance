"""Cluster worker-set resolution + multi-role plan validation (scenario agnostic).

Both multi-role scenarios (writer/reader) resolve their worker set the same
way: k8s = all Ready nodes via the caller's discovery callable; ssh = every
non-internal cluster node.  The plan then gets the real node names attached
per slot.  Validation fails BEFORE any cluster resource is touched.
"""


def cluster_workers(cluster, dry, k8s_worker_nodes):
    """(is_k8s, node_names) for this run; empty set is an explicit error."""
    if cluster.get("_controller") is not None:
        names = list(k8s_worker_nodes(cluster, dry))
        is_k8s = True
    else:
        names = sorted(n for n in (cluster.get("nodes") or {})
                       if not str(n).startswith("_"))
        is_k8s = False
    if not names:
        raise RuntimeError(
            "scenario requires a non-empty cluster node set (N): put worker "
            "nodes in cluster.json (ssh) or use a k8s cluster with Ready "
            "nodes")
    return is_k8s, names


def attach_nodes(plan, node_names):
    """Materialize the plan's slot -> node name (ssh only; k8s pods come later)."""
    for entry in (plan.get("writers") or []) + (plan.get("readers") or []):
        entry["node"] = node_names[entry["slot"]]
    return plan


def validate_multi_role_plan(plan, cfg, label):
    """notify_count / duration invariants shared by writer+reader scenarios."""
    if plan["notify_count"] < 1:
        raise RuntimeError("{} config requires notify_count >= 1".format(label))
    if plan["notify_count"] > len(plan["readers"]):
        raise RuntimeError(
            "notify_count={} exceeds reader count {} "
            "(reader.count_per_node x N)".format(
                plan["notify_count"], len(plan["readers"])))
    duration = cfg.get("duration", None)
    if not duration or float(duration) <= 0:
        raise RuntimeError(
            "{} config requires duration > 0 (missing or invalid)".format(
                label))
