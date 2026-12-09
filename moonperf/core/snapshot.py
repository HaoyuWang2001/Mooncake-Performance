"""后处理冻结视图：集群浅快照。

主线程在下一个 workload 部署时会继续往 ``cluster["nodes"]`` 追加 k8s pod
条目；后台后处理线程若迭代这个活 dict 会触发
``dictionary changed size during iteration``。本模块只做纯数据拷贝（无轴
概念）：顶层浅拷 + nodes 一层浅拷；节点值 dict 在该 config 结束后即冻结，
共享安全。
"""


def cluster_snapshot(cluster):
    snap = dict(cluster or {})
    snap["nodes"] = dict((cluster or {}).get("nodes") or {})
    return snap
