"""C 层 · 部署轴（接口定义，空实现）。

部署决定"在哪里、以什么方式执行"：建工作单元、传文件、起停进程、清残留。
不出现引擎或场景概念。
"""


class Deploy:
    # ---- workload 级机械动作 ----
    def create_workers(self, ctx, plan):
        """创建工作单元并等其就绪：k8s 建 pod；ssh 的节点本身即工作单元。"""
        ...

    def upload_files(self, ctx, plan, files):
        """把文件传到各工作单元。"""
        ...

    def remove_keys(self, ctx, workload, scope, target=None):
        """清 store key。scope ∈ {"pre-run", "config-end", "full"}。"""
        ...

    def start(self, ctx, workload, command):
        """启动一个实例进程。"""
        ...

    def stop(self, ctx, workload, entry):
        """停止一个实例进程。"""
        ...

    def is_running(self, ctx, workload, entry):
        """实例进程是否仍在运行。"""
        ...

    def cleanup_workers(self, ctx, plan):
        """清理本 workload 的全部工作单元：停进程 / 删 pod / 停监视器 / 清远端临时目录。"""
        ...

    def collect_profiling(self, ctx, workload):
        """回拉性能诊断产物（未开启诊断时为空操作）。"""
        ...


class SshDeploy(Deploy):
    """直连节点（ssh/scp）。"""


class K8sDeploy(Deploy):
    """k8s（kubectl / pod / 命名空间）。"""
