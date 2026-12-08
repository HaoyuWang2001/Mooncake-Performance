"""B · 开跑前操作【占位，待单独设计】。

接口契约：只读 RunSpec，产出运行上下文（ctx），并完成本次运行的部署准备
与上次残留的清理。ctx 至少包含：

    ts               本次运行的时间戳标识
    ts_dir           本次运行的结果目录
    deploy           部署轴（ssh | k8s）
    dry_run          是否 dry-run（C 读取它决定只打印还是执行）
    flags            RunSpec 的 CLI 快照
    cluster          活化的部署配置（适配器、控制器、节点）
    globals          活化的全局配置（容量、工作区等）
    profile          诊断配置原文
    matrix           诊断矩阵
    stop_file        停止标志文件
    cluster_snapshot 后处理用的集群快照
    store_nodes      参与 store 的节点名
"""


def pre_run(run_specs):
    """RunSpec → 运行上下文（ctx）。【待设计】"""
    raise NotImplementedError("开跑前操作待设计")


def prepare_environment(ctx):
    """准备本次运行的部署环境。【待设计】"""
    ...


def cleanup_leftovers(ctx):
    """清理上次运行的残留：远端进程台账（.state）、k8s 残留命名空间。【待设计】"""
    ...
