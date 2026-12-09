"""B 层测试夹具入口：公共猴补（pre_run / D·E / 停止检查 / 后台队列）。"""
import pytest

from . import fixtures


@pytest.fixture
def env(monkeypatch):
    """预装配的 ctx + 猴补：pre_run → 固定 ctx；D/E → 记录式；停止 → 通过。"""
    ctx = fixtures.make_ctx()
    monkeypatch.setattr(fixtures.prerun, "pre_run",
                        lambda run_specs: ctx)
    monkeypatch.setattr(fixtures.mainloop, "Collector",
                        fixtures.RecordingCollector)
    monkeypatch.setattr(fixtures.mainloop, "Reporter",
                        fixtures.RecordingReporter)
    monkeypatch.setattr(fixtures.lifecycle, "register_cleanup",
                        lambda ctx: None)
    monkeypatch.setattr(fixtures.lifecycle, "unregister_cleanup",
                        lambda: None)
    monkeypatch.setattr(fixtures.lifecycle, "check_stop", lambda: None)
    monkeypatch.setattr(fixtures.lifecycle, "reap_leftovers",
                        lambda ctx: None)
    monkeypatch.setattr(fixtures.background, "submit", lambda *a, **k: None)
    monkeypatch.setattr(fixtures.background, "join", lambda *a, **k: [])
    return ctx
