"""C 层输入夹具：记录式假三轴 + workload/ctx 工厂（模板契约用）。"""
from moonperf.execution.deploy import Deploy
from moonperf.execution.engine import Engine
from moonperf.execution.runner import Runner
from moonperf.execution.scenario import Scenario


class FakeStop(RuntimeError):
    """模板契约测试用的停止异常（真实由 B 的 ctx["stop_exception"] 注入）。"""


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


def make_ctx(**over):
    ctx = {
        "ts": "t", "ts_dir": "/tmp/res", "deploy": "ssh", "dry_run": False,
        "flags": {"pull_raw_logs": False, "png": False},
        "stop_exception": FakeStop,
    }
    ctx.update(over)
    return ctx
