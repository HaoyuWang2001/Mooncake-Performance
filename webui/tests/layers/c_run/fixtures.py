"""C 层输入夹具：记录式假三轴 + 假部署端口 + workload/ctx 工厂。"""
import utils as utils_module

from moonperf.deployments.k8s import deployment as k8s_deployment_module
from moonperf.deployments.k8s import lifecycle as k8s_lifecycle_module
from moonperf.deployments.k8s import workers as k8s_workers_module
from moonperf.deployments.ssh import deployment as ssh_deployment_module
from moonperf.deployments.ssh import scripts as ssh_scripts_module
from moonperf.engines.kvtest import plan as kvtest_plan_module
from moonperf.execution import capacity as capacity_module
from moonperf.execution import cleanup as cleanup_ops
from moonperf.execution import deploy as deploy_module
from moonperf.execution import engine as engine_module
from moonperf.execution import remove_keys as remove_keys_module
from moonperf.execution.deploy import Deploy, K8sDeploy, SshDeploy
from moonperf.execution.engine import Engine
from moonperf.execution.runner import Runner
from moonperf.execution.scenario import Scenario
from moonperf.scenarios.basic import scenario as basic_scenario_module
from moonperf.scenarios.pipeline import scenario as pipeline_scenario_module


class FakeStop(RuntimeError):
    """模板契约测试用的停止异常（真实由 B 的 ctx["stop_exception"] 注入）。"""


class FakePort:
    """Deployment 端口的记录式假实现（exec 返回值可编程）。"""

    def __init__(self):
        self.events = []
        self.calls = []
        self.exec_result = ""
        self.activate_info = {}

    def activate(self, cluster):
        self.events.append("activate")
        self.calls.append(("activate", cluster))
        return dict(self.activate_info)

    def prepare_run(self, cluster, *, ts, dry_run=False):
        self.events.append("prepare_run")
        self.calls.append(("prepare_run", ts, dry_run))

    def ensure_workers(self, cluster, plan, *, ts, cfg_name, dry_run=False):
        self.events.append("ensure_workers")
        self.calls.append(("ensure_workers", cfg_name))

    def wait_ready(self, cluster, plan, *, timeout_s, dry_run=False):
        self.events.append("wait_ready")
        self.calls.append(("wait_ready", timeout_s))

    def ship_payloads(self, cluster, plan, files, *, ts, cfg_name,
                      dry_run=False):
        self.events.append("ship_payloads")
        self.calls.append(("ship_payloads", list(files),
                           (plan or {}).get("name")))

    def exec(self, target, cmd, *, dry_run=False):
        self.events.append("exec")
        self.calls.append(("exec", target, cmd, dry_run))
        return self.exec_result

    def pull(self, target, remote_glob, local_dir):
        self.events.append("pull")
        self.calls.append(("pull", target, remote_glob, local_dir))
        return [local_dir]

    def teardown(self, cluster, *, trigger, targets=None, dry_run=False,
                 globals_cfg=None):
        self.events.append("teardown:" + trigger)
        self.calls.append(("teardown", trigger, globals_cfg))

    def diagnostics(self, cluster, involved, **kwargs):
        self.events.append("diagnostics")
        self.calls.append(("diagnostics", list(involved), kwargs))


class RecordingScenario(Scenario):
    def __init__(self, events, result=None, raises=None):
        self.events = events
        self.result = result if result is not None else {
            "sweep_target": {"node": "n1"},
            "report_kwargs": {"mode": "basic"},
        }
        self.raises = raises
        self.seen = {}

    def plan(self, workload):
        self.events.append("scenario.plan")
        return {"entries": []}

    def prepare(self, ctx, plan):
        self.events.append("scenario.prepare")
        self.seen["prepared"] = (ctx, plan)

    def execute(self, ctx, workload, plan, engine, deploy):
        self.events.append("scenario.execute")
        self.seen.update(ctx=ctx, workload=workload, plan=plan,
                         engine=engine, deploy=deploy)
        if self.raises is not None:
            raise self.raises
        return self.result


class RecordingEngine(Engine):
    def __init__(self, events, plan=None, raises=None):
        self.events = events
        self.plan = plan if plan is not None else {"entries": ["e1"]}
        self.raises = raises

    def realize(self, plan):
        self.events.append("engine.realize")
        if self.raises is not None:
            raise self.raises
        return self.plan

    def prepare(self, ctx, plan, deploy):
        self.events.append("engine.prepare")

    def files(self, plan):
        self.events.append("engine.files")
        return ["bench.py"]


class RecordingDeploy(Deploy):
    def __init__(self, events):
        self.events = events
        self.calls = []

    def create_workers(self, ctx, plan):
        self.events.append("deploy.create_workers")

    def upload_files(self, ctx, plan, files):
        self.events.append("deploy.upload_files")
        self.calls.append(("upload_files", list(files)))

    def remove_keys(self, ctx, workload, scope, target=None):
        self.events.append("deploy.remove_keys:" + scope)
        return True

    def pull_files(self, ctx, plan, pattern, to, *, worker=None):
        self.events.append("deploy.pull_files")
        self.calls.append(("pull_files", pattern, to))
        return [to]

    def cleanup_workers(self, ctx, plan):
        self.events.append("deploy.cleanup_workers")

    def report_failing(self, ctx, plan, exc):
        self.events.append("deploy.report_failing")
        self.calls.append(("report_failing", plan, exc))


class RecordingCDeploy(Deploy):
    """引擎协议测试用记录式 deploy：exec/http 结果可编程。"""

    def __init__(self, events=None, http_ok=True, exec_result=""):
        self.events = events if events is not None else []
        self.calls = []
        self.http_ok = http_ok
        self.http_results = None      # 可选：按调用序列消费的 http 结果
        self.exec_result = exec_result

    def exec(self, ctx, worker, command, **kwargs):
        self.events.append(("exec", worker))
        self.calls.append(("exec", worker, command))
        return self.exec_result

    def exec_long(self, ctx, worker, command, *, label, **kwargs):
        self.events.append(("exec_long", worker))
        self.calls.append(("exec_long", worker, command, kwargs))

    def http(self, ctx, worker, port, path, *, timeout=5, method="POST"):
        self.events.append(("http", path))
        self.calls.append(("http", worker, port, path))
        if self.http_results is not None:
            return self.http_results.pop(0) if self.http_results else True
        return self.http_ok

    # ---- 模板/场景调用到的 workload 级动作（仅记录）----
    def create_workers(self, ctx, plan):
        self.events.append("create_workers")

    def upload_files(self, ctx, plan, files):
        self.events.append("upload_files")
        self.calls.append(("upload_files", list(files)))

    def remove_keys(self, ctx, workload, scope, target=None):
        self.events.append("remove_keys:" + scope)
        self.calls.append(("remove_keys", scope, target))
        return True

    def pull_files(self, ctx, plan, pattern, to, *, worker=None):
        self.events.append("pull_files")
        self.calls.append(("pull_files", pattern, to, worker))
        return []

    def cleanup_workers(self, ctx, plan):
        self.events.append("cleanup_workers")

    def report_failing(self, ctx, plan, exc):
        self.events.append("report_failing")
        self.calls.append(("report_failing", plan, exc))


class FakeRunner(Runner):
    """把三轴替换为记录式假实现的绑定 Runner。"""

    def __init__(self, events, scenario=None, engine=None, deploy=None):
        super().__init__()
        self.scenario = scenario or RecordingScenario(events)
        self.engine = engine or RecordingEngine(events)
        self.deploy = deploy or RecordingDeploy(events)


def make_workload(name="w1"):
    return {"engine": "python", "scenario": "basic", "deploy": "ssh",
            "workload": {"name": name,
                         "path": "configs/x/" + name + ".json", "cfg": {}}}


def make_cluster(deploy="ssh", controller=None):
    cluster = {"_deploy": deploy,
               "nodes": {"n1": {"ip": "10.0.0.1"}}}
    if controller is not None:
        cluster["_controller"] = controller
    return cluster


def make_ctx(**over):
    ctx = {
        "ts": "t", "ts_dir": "/tmp/res", "deploy": "ssh", "dry_run": False,
        "flags": {"pull_raw_logs": False, "png": False},
        "stop_exception": FakeStop,
        "cluster": make_cluster(),
        "globals": {},
        "cluster_session": {},
        "check_stop": lambda: None,
    }
    ctx.update(over)
    return ctx
