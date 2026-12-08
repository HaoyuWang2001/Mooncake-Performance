"""C 层 · 引擎轴（接口定义，空实现）。

引擎决定"怎么启动"：启动命令、实例配置、节点侧需要哪些文件。
不出现场景或部署概念。
"""


class Engine:
    def adapt(self, plan):
        """按引擎规则改写场景计划（如 kvtest 的 split-pod 适配）。"""
        ...

    def files(self, plan):
        """节点侧需要的文件清单：脚本 / 实例配置 / 引擎二进制。"""
        ...

    def command(self, entry):
        """一个实例的启动命令。"""
        ...


class Python(Engine):
    """python 客户端引擎。"""


class Kvtest(Engine):
    """mooncake_kvtest 二进制引擎。"""
