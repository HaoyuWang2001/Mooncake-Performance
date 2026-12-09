"""C 层 · 部署轴（接口定义，空实现）。

部署决定"在哪里、以什么方式执行"：传输通道与资源生命周期。
不出现引擎实现或场景逻辑的概念——计划数据一律经参数传入。
"""


class Deploy:
    # ---- workload 级机械动作 ----
    def create_workers(self, ctx, plan):
        """按计划创建工作单元并等就绪：k8s 建 ConfigMap/pod/Deployment；
        ssh 的节点本身即工作单元（空操作）。"""
        ...

    def upload_files(self, ctx, plan, files):
        """把文件清单传到各工作单元（脚本 / 实例配置 / 二进制）。"""
        ...

    def exec(self, ctx, worker, command, **kwargs):
        """在工作单元上执行命令（ssh exec / kubectl exec）。
        worker = 计划中的工作单元标识；kwargs 透传进度/心跳/期望时长。"""
        ...

    def http(self, ctx, worker, path, *, timeout=5):
        """向工作单元上的受管进程发 HTTP 控制/查询（节点 IP / pod IP）。"""
        ...

    def pull_files(self, ctx, plan, pattern, to, *, worker=None):
        """按 glob 回拉文件到本地目录（ssh scp / kubectl cp）；
        worker=None 表示计划内全部工作单元。"""
        ...

    def remove_keys(self, ctx, workload, scope, target=None):
        """清 store key（脚本 + 通道的机械动作）。

        scope 是调用点语义，deploy 内部映射到实际 key 范围与时机：
          "pre-run"    本 workload 起跑前（全量）
          "run"        某一测量窗口前（全量，防残留）
          "config-end" 本 workload 收尾（只清本 config 写入的 key 前缀）
          "full"       整次运行收尾（全量；预检发现 store 已空则跳过）。
        返回是否真的执行（预检跳过 → False，供收尾的条件回拉判断）。
        """
        ...

    def cleanup_workers(self, ctx, plan):
        """本 workload 的进程级幂等收尾：杀残余进程、停监视器、
        清远端临时目录。不删工作单元本身（pod 删除归 run 级）。"""
        ...

    # ---- run 级机械动作（B 的 lifecycle / prerun 调用）----
    def prepare_environment(self, ctx):
        """准备本次运行的部署环境：k8s 建命名空间/工作区；ssh 空操作。"""
        ...

    def cleanup_leftovers(self, ctx):
        """清理上次运行的残留：.state 台账 reap、k8s 残留命名空间。"""
        ...

    def cleanup_on_exit(self, ctx):
        """正常结束：拆除部署环境（k8s 删命名空间与工作区）。"""
        ...

    def cleanup_on_stop(self, ctx):
        """被停止：杀本次启动的远端进程、删 k8s 命名空间。"""
        ...

    def cleanup_cluster(self, ctx):
        """--clean-up：删除集群每个节点上的整个测试目录。"""
        ...

    def cleanup_run_workers(self, ctx):
        """run 级工作单元删除：本 run 建过的全部 pod/Deployment/ConfigMap。"""
        ...


class SshDeploy(Deploy):
    """直连节点（ssh/scp）。"""


class K8sDeploy(Deploy):
    """k8s（kubectl / pod / 命名空间）。"""
