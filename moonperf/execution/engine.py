"""C 层 · 引擎轴：逻辑计划 → 物理进程拓扑、节点侧文件，以及控制协议。

不出现场景名或部署实现的概念——计划数据与通道一律经参数获得。
本文件第一批实现 realize / files；launch / start / wait / stop / gen_data
（协议与长命令传输）随后续批次填充。
"""
from moonperf.engines.kvtest import plan as kvtest_plan


class Engine:
    def realize(self, plan):
        """逻辑计划 → 物理计划：进程拓扑。"""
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
    """python 客户端引擎：一次窗口的拉起形态由计划形状决定。"""

    def realize(self, plan):
        """逻辑计划即物理拓扑：单角色 combo 各成一个批处理命令；
        多角色实例各成一个受管进程。"""
        plan = dict(plan or {})
        processes = []
        for c, t, ds in plan.get("runs") or []:
            processes.append({"kind": "batch", "clients": c,
                              "threads": t, "size": ds})
        for w in plan.get("writers") or []:
            processes.append(dict(w, kind="managed", role="writer"))
        for r in plan.get("readers") or []:
            processes.append(dict(r, kind="managed", role="reader"))
        plan["processes"] = processes
        return plan

    def files(self, plan):
        return ["run_benchmark_basic.sh", "run_benchmark_pipeline.sh",
                "mooncake_benchmark_client.py", "bench_etcd.py",
                "logstats.py", "quantiles.py", "tracestats.py"]


class Kvtest(Engine):
    """mooncake_kvtest 二进制引擎：受管形态（逐实例进程 + 控制协议）。"""

    def realize(self, plan):
        """在场景资源拓扑上做适配：单角色 → single_role_plan；
        多角色 → split/separate 适配。"""
        plan = dict(plan or {})
        cfg = plan.get("cfg") or {}
        role = plan.get("role")
        if role:
            base = plan.get("base") or plan
            return kvtest_plan.single_role_plan(cfg, base, role)
        return kvtest_plan.adapt_plan(
            cfg, plan, int(plan.get("node_count", 1)))

    def files(self, plan):
        cfg = (plan or {}).get("cfg") or {}
        files = ["run_kvtest.sh"]
        binary = str(((cfg.get("kvtest") or {}).get("binary_local"))
                     or "").strip()
        if binary:
            files.append(binary)
        return files
