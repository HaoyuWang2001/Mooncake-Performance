import sys, os
sys.path.insert(0, '/home/haoyu/Mooncake-Performance')
import benchmark as bm


def test_map_failure_warns_instead_of_typeerror(monkeypatch):
    """失败分支曾因循环变量 log 遮蔽日志函数而抛 'str' object is not callable。"""
    msgs = []
    monkeypatch.setattr(bm, "log", lambda m: msgs.append(m))
    monkeypatch.setattr(bm, "log_detail", lambda m: msgs.append(m))
    monkeypatch.setattr(bm, "resolve_venv", lambda *a, **k: "python3")
    monkeypatch.setattr(bm, "_hifreq_sample_rate", lambda: 1.0)

    def boom(*a, **k):
        raise RuntimeError("ssh down")
    monkeypatch.setattr(bm, "ssh_check_output", boom)
    node = {"ip": "10.0.0.1", "name": "n1"}
    out = bm.run_logstats_map({}, node, ["/r/a.log"], "/scripts", {})
    assert out == []                    # 失败的产物不能进回拉清单
    assert any("[WARN] [map] logstats failed" in m for m in msgs), msgs
    out2 = bm.run_tracestats_map({}, node, ["/r/a.glog"], "/scripts", {})
    assert out2 == []
    assert any("[WARN] [map] tracestats failed" in m for m in msgs), msgs


def test_map_and_pull_lists_only_produced_files(monkeypatch, tmp_path):
    """map 失败的产物不进入回拉/拉取清单（否则 pull 直接判场景失败）。"""
    pulled = []
    monkeypatch.setattr(bm, "run_logstats_map",
                        lambda *a, **k: ["/r/a.log.stats.json"])
    monkeypatch.setattr(bm, "run_tracestats_map", lambda *a, **k: [])
    monkeypatch.setattr(bm, "_pipeline_pull_parallel",
                        lambda cluster, groups, local, dry, workers=None:
                        pulled.extend(groups[0][1]) or 0)
    groups = [({"ip": "10.0.0.1"}, ["/r/a.log", "/r/a.log.glog"], "g", "n1")]
    bm._map_and_pull_logs({}, groups, str(tmp_path), False, {}, "/scripts",
                          size="8MB")
    assert pulled == ["/r/a.log.stats.json"]


def _fake_maps(monkeypatch, seen):
    def fake_logstats(cluster, node, logs, scripts, g, dry=False,
                      node_name=None, role=None, size=None, roles=None,
                      digest_k=None, csvstats=False, op=None, role_ops=None):
        seen["roles"] = dict(roles or {})
        seen["role"] = role
        seen["logs"] = list(logs)
        return []

    monkeypatch.setattr(bm, "run_logstats_map", fake_logstats)
    monkeypatch.setattr(bm, "run_tracestats_map", lambda *a, **k: [])
    monkeypatch.setattr(bm, "_pipeline_pull_parallel", lambda *a, **k: 0)


def test_explicit_file_roles_reach_map(monkeypatch, tmp_path):
    """dual 模式下 writer/reader 日志必须各自带 role（曾把 reader 标成 writer）。"""
    seen = {}
    _fake_maps(monkeypatch, seen)
    node = {"ip": "10.0.0.1"}
    groups = [(node,
               [("/r/x.dual_n1_c0_p9301.writer.log", "writer"),
                ("/r/x.dual_n1_c0_p9301.reader.log", "reader"),
                ("/r/x.dual_n1_c0_p9301.glog", None)],
               "dual c0", "n1")]
    bm._map_and_pull_logs({}, groups, str(tmp_path), False, {}, "/s",
                          size="8MB")
    assert seen["roles"] == {
        "/r/x.dual_n1_c0_p9301.writer.log": "writer",
        "/r/x.dual_n1_c0_p9301.reader.log": "reader"}
    assert seen["role"] is None
    assert seen["logs"] == ["/r/x.dual_n1_c0_p9301.writer.log",
                            "/r/x.dual_n1_c0_p9301.reader.log"]


def test_role_filename_fallback_still_works(monkeypatch, tmp_path):
    """旧式纯字符串分组仍按文件名兜底识别 role。"""
    seen = {}
    _fake_maps(monkeypatch, seen)
    node = {"ip": "10.0.0.1"}
    groups = [(node, ["/r/x.dual_n1_c0_p9301.writer.log",
                       "/r/x.dual_n1_c0_p9301.glog"], "w", "n1")]
    bm._map_and_pull_logs({}, groups, str(tmp_path), False, {}, "/s",
                          size="8MB")
    assert seen["role"] == "writer" and seen["roles"] == {}


def test_empty_venv_falls_back_to_python3(monkeypatch):
    """venv 留空时 runner 回退 python3，map 也必须回退（曾经是空命令 rc=127）。"""
    msgs = []
    monkeypatch.setattr(bm, "log_detail", lambda m: msgs.append(m))
    out = bm.run_logstats_map({"venvs": {}, "venv": ""}, {"ip": "10.0.0.1"},
                              ["/r/a.log"], "/s", {}, dry=True)
    assert out == ["/r/a.log.stats.json"]
    assert any("python3 /s/logstats.py" in m for m in msgs), msgs
    msgs.clear()
    out2 = bm.run_tracestats_map({"venvs": {}, "venv": ""}, {"ip": "10.0.0.1"},
                                 ["/r/a.glog"], "/s", {}, dry=True)
    assert out2 == ["/r/a.glog.trace.json"]
    assert any("python3 /s/tracestats.py" in m for m in msgs), msgs


def _meta_file(path, **meta):
    path.write_text(__import__("json").dumps({"meta": meta,
                                              "global": {}, "ops": {},
                                              "summaries": []}),
                    encoding="utf-8")
    return path


def test_small_run_threshold_counts_glog(monkeypatch, tmp_path):
    """自动回拉阈值必须把 .glog 体积算进去（原只算 .log，会把 GB glog 一起拉回）。"""
    local = tmp_path
    stats_p = _meta_file(local / "a.log.stats.json", bytes=80 * 1024 ** 2)
    trace_p = _meta_file(local / "a.log.glog.trace.json",
                         bytes=40 * 1024 ** 2)
    calls = []
    monkeypatch.setattr(bm, "run_logstats_map", lambda *a, **k: [str(stats_p)])
    monkeypatch.setattr(bm, "run_tracestats_map",
                        lambda *a, **k: [str(trace_p)])
    monkeypatch.setattr(bm, "_resolve_glog_inputs",
                        lambda cluster, node, gdir, legacy, dry=False:
                        (["/r/a.glog"], "/r/a.glog"))
    monkeypatch.setattr(bm, "_pipeline_pull_parallel",
                        lambda cluster, groups, d, dry, workers=None:
                        calls.append(list(groups[0][1])) or 0)
    node = {"ip": "10.0.0.1"}
    groups = [(node, [("/r/a.log", "writer"), ("/r/a.log.glog", "writer")],
               "w", "n1")]
    bm._map_and_pull_logs({}, groups, str(local), False, {}, "/s", size="8MB")
    assert len(calls) == 1          # 120MB > 100MB：只拉统计，不拉 raw/glog

    trace_p = _meta_file(local / "b.log.glog.trace.json", bytes=1 * 1024 ** 2)
    stats_p = _meta_file(local / "b.log.stats.json", bytes=2 * 1024 ** 2)
    calls.clear()
    groups = [(node, [("/r/b.log", "writer"), ("/r/b.log.glog", "writer")],
               "w", "n1")]
    bm._map_and_pull_logs({}, groups, str(local), False, {}, "/s", size="8MB")
    assert len(calls) == 2 and "/r/b.log" in calls[1]   # 3MB -> 连 raw 一起拉


def test_map_pod_payload_carries_trace_trees():
    """map 侧 pod 平铺脚本清单必须带 trace_trees.py 与全部树 JSON：
    tracestats 在 pod 内 import trace_trees（树是其 schema 依赖），
    漏发 = 每个 pod 的 trace map 全部失败（事故 20261128-1331：import
    Traceback → no trace product → 场景 FAIL）。"""
    tree_dir, files = bm._trace_tree_payload()
    names = [f for f, _ in files]
    assert "trace_trees.py" in names
    assert "_schema.json" in names            # 平铺布局标记
    for op in ("get_buffer", "get_into", "put", "upsert", "remove",
               "batch_put"):
        assert op + ".json" in names, op
    for fname, src in files:                  # 清单引用的文件必须真实存在
        assert os.path.isfile(os.path.join(src, fname)), (fname, src)
    assert tree_dir.endswith(os.path.join("configs", "_trace_trees"))


def test_controller_reduce_stage_carries_trace_trees():
    """controller partial reduce 的脚本清单同样带树：kvtest_partial_
    reduce 在 controller 上 import report → trace_trees（事故
    20261128-1355：ModuleNotFoundError → partial reduce rc=1 → 收集
    阶段 FAIL，此时 pod 内 map 已成功、产物白白拉回）。"""
    stage = bm._controller_reduce_stage()
    base = [os.path.basename(p) for p in stage]
    for name in ("logstats.py", "report.py", "kvtest_partial_reduce.py",
                 "trace_trees.py", "_schema.json", "get_buffer.json",
                 "put.json"):
        assert name in base, name
    for p in stage:
        assert os.path.isfile(p), p


def test_map_timeout_env_and_passthrough(monkeypatch):
    """map 超时可配（MC_MAP_TIMEOUT），并真正传给 ssh/exec。"""
    monkeypatch.delenv("MC_MAP_TIMEOUT", raising=False)
    assert bm._map_timeout() == 900.0
    monkeypatch.setenv("MC_MAP_TIMEOUT", "42")
    assert bm._map_timeout() == 42.0
    monkeypatch.setenv("MC_MAP_TIMEOUT", "0")
    assert bm._map_timeout() == 0.0
    seen = []
    monkeypatch.setenv("MC_MAP_TIMEOUT", "123")

    def fake_ssh(ip, node, cmd, dry_run=False, quiet=False, timeout=None):
        seen.append(timeout)
        return ""

    monkeypatch.setattr(bm, "ssh_check_output", fake_ssh)
    monkeypatch.setattr(bm, "log_detail", lambda m: None)
    monkeypatch.setattr(bm, "resolve_venv", lambda *a, **k: "python3")
    bm.run_logstats_map({}, {"ip": "10.0.0.1"}, ["/r/a.log"], "/s", {})
    bm.run_tracestats_map({}, {"ip": "10.0.0.1"}, ["/r/a.glog"], "/s", {})
    assert seen == [123.0, 123.0]
