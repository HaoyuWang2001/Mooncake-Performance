"""C 层 · 引擎轴（接口定义，空实现）。

引擎决定"怎么变成进程、怎么控制"：逻辑计划 → 物理进程拓扑、节点侧文件、
数据准备的存在性，以及拉起/栅栏/等待/停止的控制协议。
不出现场景名或部署实现的概念——通道一律经 deploy 参数获得。
"""


class Engine:
    def realize(self, plan):
        """逻辑计划 → 物理计划：进程拓扑。

        同一逻辑计划可由不同形态实现：一次窗口 = 一条命令内含多个客户端
        线程，或 = 每个实例一个独立进程；配对/拆分等引擎专属改写在此完成。
        """
        ...

    def files(self, plan):
        """节点侧需要的文件清单：脚本 / 实例配置 / 引擎二进制。"""
        ...

    def gen_data(self, ctx, plan, deploy):
        """数据准备的存在性与机制；时机由场景决定。
        自含数据的引擎为空操作。"""
        ...

    def launch(self, ctx, plan, deploy):
        """按控制协议拉起进程。批处理形态 = 一条阻塞到窗口结束的命令；
        受管形态 = 逐实例拉起（含门控/就绪等待）。"""
        ...

    def start(self, ctx, plan, deploy):
        """起跑栅栏（受管协议；批处理形态为空操作）。"""
        ...

    def wait(self, ctx, plan, deploy):
        """测量窗口的统一等待：心跳 + 停止检查 + 期望时长。
        批处理形态在 launch 内已完成，为空操作。"""
        ...

    def stop(self, ctx, plan, deploy):
        """按控制协议停止：显式停止、关闭通知、或等待自退。"""
        ...


class Python(Engine):
    """python 客户端引擎。"""


class Kvtest(Engine):
    """mooncake_kvtest 二进制引擎。"""
