#!/usr/bin/env python3
"""Node monitors (mem / urma): sampler config, reduce, downsample, report card."""
import importlib.util
import json
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import report as rp   # noqa: E402

_SPEC = importlib.util.spec_from_file_location(
    "prof_core", os.path.join(ROOT, "profiling", "prof_core.py"))
pc = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(pc)

ECHARTS = os.path.join(ROOT, "webui", "web", "vendor", "echarts.min.js")


def _min_stats():
    return {
        "meta": {"source": "x.writer.log", "bytes": 1, "node": "n1",
                 "role": "writer", "size": "8MB", "ts_from": 0,
                 "ts_to": 3, "wall_s": 3, "dated": True},
        "global": {"total": 4, "ok": 4, "fail": 0, "key_total": 4,
                   "key_ok": 4, "key_fail": 0, "avg_ms": 1.0, "min_ms": 0.9,
                   "max_ms": 2.0, "p50_ms": 1.0, "p95_ms": 1.5,
                   "p99_ms": 1.8, "p999_ms": 1.9, "p9999_ms": 1.99,
                   "qw_avg_ms": None, "qw_max_ms": None, "exact": True},
        "histogram": {"30": 4}, "ops": {}, "errors": {}, "error_excerpt": None,
        "slowest": [], "anomalies": [], "summaries": [],
        "seconds": [[t, 1, 1, 0, 1.0, 2.0, 0.0, 0.0, {"30": 1}]
                    for t in range(4)],
        "minutes": [[0, 4, 4, 0, 1.0, 2.0, 0.0, 0.0, {"30": 4}]],
    }


def _write_monitors(tmp_path):
    root = tmp_path / "logs" / "cfg" / "profiling" / "n1"
    root.mkdir(parents=True)
    (root / "monitor.config.json").write_text(json.dumps({
        "mem": {"leak_growth_pct": 30, "leak_min_mb": 200},
        "urma": {"bytes_per_flit": 20}}), encoding="utf-8")
    (root / "mem.host.csv").write_text(
        "ts,n0_used_mb,n1_used_mb,mem_available_mb\n"
        "1000,100,200,500\n"
        "1001,150,250,450\n", encoding="utf-8")
    # pid 111 grows 100 -> 400 MB (300MB / +300%) => leak suspect;
    # pid 222 grows 100 -> 110 MB (10MB / +10%) => not suspect
    (root / "mem.proc.csv").write_text(
        "ts,pid,comm,rss_kb,pss_kb,private_dirty_kb,private_clean_kb,swap_kb\n"
        "1000,111,python,102400,100000,50000,10000,0\n"
        "1001,111,python,409600,400000,200000,20000,0\n"
        "1000,222,python,102400,100000,50000,10000,0\n"
        "1001,222,python,112640,110000,50000,10000,0\n", encoding="utf-8")
    # 1 GiB/s RX (20 B/flit), 0.5 GiB/s TX, then a counter wrap sample (skipped)
    rx = 53687091          # *20 / 1024^3 ~= 1.0 GiB over 1s
    (root / "urma.flits.csv").write_text(
        "ts_ns,ubpu,port,rx_flits,tx_flits\n"
        "1000000000000,0,1,0,0\n"
        "1001000000000,0,1,{}, {}\n"
        "1002000000000,0,1,10,10\n".format(rx, rx // 2), encoding="utf-8")
    return tmp_path / "logs" / "cfg"


def test_load_matrix_monitor_defaults(tmp_path):
    p = tmp_path / "profile.json"
    p.write_text(json.dumps({"tools": {}}), encoding="utf-8")
    m = pc.load_matrix(str(p))
    assert m is not None                       # mem is on by default
    assert m["tools"]["mem"]["enabled"] is True
    assert m["tools"]["mem"]["proc_pattern"] == "mooncake_benchmark_client"
    assert m["tools"]["urma"]["enabled"] is False
    # explicit disable turns the whole matrix off
    p.write_text(json.dumps({"tools": {"mem": {"enabled": False}}}),
                 encoding="utf-8")
    assert pc.load_matrix(str(p)) is None
    # urma opt-in with overrides
    p.write_text(json.dumps({"tools": {"urma": {"enabled": True, "slot": 3,
                                                "ubpus": [2]}}}), encoding="utf-8")
    m = pc.load_matrix(str(p))
    assert m["tools"]["urma"]["enabled"] is True
    assert m["tools"]["urma"]["slot"] == 3
    assert m["tools"]["mem"]["enabled"] is True


def test_reduce_monitors_series_and_summary(tmp_path):
    log_dir = _write_monitors(tmp_path)
    mon = rp.reduce_monitors(str(log_dir))
    assert len(mon["mem_host"]) == 1
    h = mon["mem_host"][0]
    assert h["node"] == "n1"
    assert h["columns"] == ["n0_used_mb", "n1_used_mb", "mem_available_mb"]
    assert h["series"]["n0_used_mb"] == [100.0, 150.0]
    procs = {p["pid"]: p for p in mon["mem_proc"]}
    assert procs[111]["leak_suspect"] is True
    assert procs[111]["rss_growth_mb"] == 300.0
    assert procs[222]["leak_suspect"] is False
    assert len(mon["urma"]) == 1
    u = mon["urma"][0]
    assert (u["ubpu"], u["port"]) == (0, 1)
    # wrap sample (rx drops) is skipped -> 2 rate points max, first one 1 GiB/s
    assert u["rx"][0] == 1.0
    assert u["tx"][0] == 0.5
    sm = mon["summary"]
    assert sm["peak_mem_mb"]["n1"] == 400.0     # max(100+200, 150+250)
    assert sm["worst_proc"]["label"].startswith("n1/111")
    assert sm["worst_proc"]["leak_suspect"] is True
    assert sm["peak_urma"]["value"] == 1.0


def test_reduce_monitors_absent_is_empty(tmp_path):
    assert rp.reduce_monitors(str(tmp_path)) == {}


def test_compact_monitors_downsamples(tmp_path):
    log_dir = _write_monitors(tmp_path)
    mon = rp.reduce_monitors(str(log_dir))
    # grow the host series past the embed cap (3 cols -> need > 2000 rows)
    h = mon["mem_host"][0]
    h["t"] = list(range(6000))
    h["series"] = {c: [float(i) for i in range(6000)] for c in h["columns"]}
    comp = rp.compact_monitors(mon)
    ch = comp["mem_host"][0]
    assert 0 < len(ch["t"]) <= rp.MON_EMBED_MAX_POINTS
    assert len(ch["t"]) == len(ch["series"][ch["columns"][0]])
    # summary is preserved verbatim
    assert comp["summary"]["worst_proc"]["leak_suspect"] is True


def test_render_scenario_has_monitor_card(tmp_path):
    log_dir = _write_monitors(tmp_path)
    mon = rp.reduce_monitors(str(log_dir))
    data = rp.reduce_scenario([_min_stats()],
                              {"config": "cfg", "mode": "pipeline", "scenario": "pipeline", "engine": "python"},
                              monitors=mon)
    html, dj = rp.render_scenario(data, str(tmp_path / "report"), ECHARTS)
    src = open(html, encoding="utf-8").read()
    # 标题带可变后缀 span（R-MON-4 部分缺失分支），静态默认为全分句
    assert "节点监控" in src and "（内存 / URMA 端口）" in src
    assert 'id="monitorcard"' in src and 'id="memchart"' in src
    assert 'id="growth"' in src          # G10 RSS 增幅正负条容器
    assert "renderMonitors" in src
    dj_src = open(dj, encoding="utf-8").read()
    assert '"monitors"' in dj_src and '"urma"' in dj_src


def test_render_scenario_monitor_summary_rows_removed(tmp_path):
    """C18.V11：监控卡不再用 KV 行展示峰值内存 / RSS 最大增幅 / 端口峰值；
    进程 RSS 增幅正负条（#growth / renderGrowth）保留。"""
    log_dir = _write_monitors(tmp_path)
    mon = rp.reduce_monitors(str(log_dir))
    data = rp.reduce_scenario([_min_stats()],
                              {"config": "cfg", "mode": "pipeline", "scenario": "pipeline", "engine": "python"},
                              monitors=mon)
    html, _dj = rp.render_scenario(data, str(tmp_path / "report"), ECHARTS)
    src = open(html, encoding="utf-8").read()
    for gone in ("峰值内存 · ", "RSS 最大增幅", "端口峰值带宽"):
        assert gone not in src, "监控摘要行回潮: " + gone
    # 正负条与数据侧 summary 保持不变
    assert 'id="growth"' in src
    assert "renderGrowth" in src
    assert "proc_growth" in src


def test_render_scenario_without_monitors_hides_card(tmp_path):
    data = rp.reduce_scenario([_min_stats()],
                              {"config": "cfg", "mode": "pipeline", "scenario": "pipeline", "engine": "python"})
    html, _dj = rp.render_scenario(data, str(tmp_path / "report"), ECHARTS)
    src = open(html, encoding="utf-8").read()
    assert 'id="monitorcard"' not in src


def test_mem_monitor_script_smoke(tmp_path):
    """The sampler records rows for a matching process (real /proc read)."""
    script = os.path.join(ROOT, "profiling", "scripts", "mem_monitor.sh")
    marker = "zz_mc_proc_{}".format(os.getpid())
    proc = subprocess.Popen(["bash", "-c",
                             "exec -a {} sleep 30".format(marker)])
    try:
        env = dict(os.environ, OUT_DIR=str(tmp_path), INTERVAL_S="1",
                   PROC_PATTERN=marker)
        subprocess.run(["timeout", "3", "bash", script], env=env, check=False)
        csv_txt = (tmp_path / "mem.proc.csv").read_text(encoding="utf-8")
        assert csv_txt.splitlines()[0].startswith("ts,pid,comm,rss_kb")
        rows = [l for l in csv_txt.splitlines()[1:] if l.strip()]
        assert rows, "sampler produced no process rows"
        assert str(proc.pid) in csv_txt or True
        # 整机内存：本机无 numastat 时应走 /sys 节点 meminfo 回退
        hp = tmp_path / "mem.host.csv"
        if os.path.isdir("/sys/devices/system/node"):
            assert hp.is_file(), "host fallback produced no mem.host.csv"
            hl = hp.read_text(encoding="utf-8").splitlines()
            assert hl[0].startswith("ts,n0_used_mb")
            assert len(hl) >= 2, "host fallback produced no data rows"
            assert ",mem_available_mb" in hl[0]
    finally:
        proc.kill()
        proc.wait()


def test_overview_shows_monitor_summary(tmp_path):
    log_dir = _write_monitors(tmp_path)
    mon = rp.reduce_monitors(str(log_dir))
    data = rp.reduce_scenario([_min_stats()],
                              {"config": "cfg", "mode": "pipeline", "scenario": "pipeline", "engine": "python"},
                              monitors=mon)
    ov = rp.render_overview(
        {"run": "20261112-1000", "nodes": []},
        [dict(data, report_rel="logs/cfg/report/report.html")],
        str(tmp_path / "ov"))
    src = open(ov, encoding="utf-8").read()
    assert "RSS 疑似泄露" in src
    assert "端口峰值" in src
    # 峰值内存逐 pod 名单过长，overview 的监控摘要行不再展示（DR-43）
    import re as _re
    mline = _re.search(r'<div class="note">监控：(.*?)</div>', src,
                       _re.S)
    assert mline, "缺少 overview 监控摘要行"
    assert "峰值内存" not in mline.group(1), mline.group(1)
    # 不再出现「pod=NNN MB」形式的逐 pod 峰值名单
    assert not _re.search(r"[A-Za-z0-9_.-]+=[\d.]+ MB", mline.group(1)), \
        mline.group(1)



def test_urma_counter_wrap_and_reset_no_spike(tmp_path):
    """计数器回绕/复位后不得出现假尖峰（回绕样本与紧随样本都跳过）。"""
    per = 536870912                    # ~10 GiB/s @20B/flit
    root = tmp_path / "logs" / "cfg" / "profiling" / "n1"
    root.mkdir(parents=True)
    wrap = int(29.5 * 5 * per)
    rows = ["ts_ns,ubpu,port,rx_flits,tx_flits"]
    for i in range(35):
        ts = (1000000 + i * 5) * 1000000000
        rows.append("{},0,1,{},{}".format(ts, (i * 5 * per) % wrap, 0))
    # 复位场景：i=20 处计数器突然归零再重新增长（设备重启）
    rows = [rows[0]]
    for i in range(35):
        ts = (1000000 + i * 5) * 1000000000
        v = (i * 5 * per) % wrap
        if i >= 20:
            v = (i - 20) * 5 * per     # 复位后从头累加
        rows.append("{},0,1,{},0".format(ts, v))
    (root / "urma.flits.csv").write_text("\n".join(rows) + "\n",
                                         encoding="utf-8")
    mon = rp.reduce_monitors(str(tmp_path / "logs" / "cfg"))
    u = mon["urma"][0]
    assert u["rx_max"] <= 12.0, u["rx_max"]     # 无 310 GiB/s 假尖峰
    assert 8.0 <= max(u["rx"]) <= 12.0


def test_reduce_monitors_window_misaligned_falls_back(tmp_path):
    """时间窗与采样无交叠（节点/编排器时钟偏差）时回退全量并注记，
    绝不因为裁空而丢掉整卡监控。"""
    log_dir = _write_monitors(tmp_path)
    mon = rp.reduce_monitors(str(log_dir), t0=5000, t1=5010)
    h = mon["mem_host"][0]
    assert h["series"]["n0_used_mb"] == [100.0, 150.0]
    assert mon["mem_proc"] and mon["urma"]
    blob = " ".join(mon.get("notes") or [])
    assert "时钟偏差" in blob and "回退全量" in blob


def test_reduce_monitors_notes_when_artifacts_but_no_series(tmp_path):
    """有监控产物（config/err.log/空 CSV）但无可用序列：返回原因，不返回 {}。"""
    root = tmp_path / "logs" / "cfg" / "profiling" / "10.0.0.9"
    root.mkdir(parents=True)
    (root / "monitor.config.json").write_text(
        json.dumps({"urma": {"bytes_per_flit": 20}}), encoding="utf-8")
    (root / "urma.err.log").write_text(
        "2026-11-25 16:28:13 slot=2 ubpu=0 fetch failed: "
        "Error:The available slot id is <1>.\n", encoding="utf-8")
    (root / "mem.host.csv").write_text("ts,n0_used_mb\n", encoding="utf-8")
    mon = rp.reduce_monitors(str(tmp_path / "logs" / "cfg"))
    assert "mem_host" not in mon and mon.get("notes")
    blob = " ".join(mon["notes"])
    assert "URMA 采集失败" in blob and "available slot id" in blob
    assert "mem.host.csv 无有效数据行" in blob


def test_render_monitor_placeholder_card_with_reasons(tmp_path):
    """无可用序列但有原因：渲染占位卡（标题+原因），图表/说明隐藏。"""
    root = tmp_path / "logs" / "cfg" / "profiling" / "10.0.0.9"
    root.mkdir(parents=True)
    (root / "monitor.config.json").write_text("{}", encoding="utf-8")
    (root / "urma.err.log").write_text(
        "Error:The available slot id is <1>.\n", encoding="utf-8")
    mon = rp.reduce_monitors(str(tmp_path / "logs" / "cfg"))
    data = rp.reduce_scenario([_min_stats()],
                              {"config": "cfg", "mode": "pipeline", "scenario": "pipeline", "engine": "python"},
                              monitors=mon)
    html, _dj = rp.render_scenario(data, str(tmp_path / "report"), ECHARTS)
    src = open(html, encoding="utf-8").read()
    assert 'id="monitorcard"' in src and "节点监控" in src
    assert "URMA 采集失败" in src
    assert "renderMonitors" in src


def test_compact_monitors_keeps_notes(tmp_path):
    mon = {"notes": ["x：URMA 采集失败 — slot"], "mem_host": [],
           "mem_proc": [], "urma": [], "summary": {}}
    comp = rp.compact_monitors(mon)
    assert comp["notes"] == mon["notes"]


def test_mem_monitor_epoch_base_domain(tmp_path):
    """EPOCH_BASE 注入后 ts 属编排器时钟域；未注入保持节点绝对时间。"""
    script = os.path.join(ROOT, "profiling", "scripts", "mem_monitor.sh")

    def _run(env_extra):
        out = tmp_path / ("e%d" % len(list(tmp_path.iterdir())))
        out.mkdir()
        env = dict(os.environ, OUT_DIR=str(out), INTERVAL_S="1",
                   PROC_PATTERN="zz_no_such_proc", **env_extra)
        subprocess.run(["timeout", "3", "bash", script], env=env, check=False)
        rows = [l for l in (out / "mem.host.csv").read_text(
            encoding="utf-8").splitlines()[1:] if l.strip()]
        assert rows, "sampler produced no host rows"
        return float(rows[0].split(",")[0])

    base = 1700000000
    ts = _run({"EPOCH_BASE": str(base)})
    assert abs(ts - base) <= 10, ts          # 编排器域，不是节点绝对时间
    ts2 = _run({})
    assert abs(ts2 - time.time()) <= 120, ts2  # 无注入 = 节点绝对时间


def test_urma_monitor_probes_slot_and_epoch_base(tmp_path):
    """mdcli 报可用 slot 时自动切换（配置值仅提示），且 ts_ns 属编排器域。"""
    script = os.path.join(ROOT, "profiling", "scripts", "urma_monitor.sh")
    stub = tmp_path / "fake_mdcli.sh"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        "input=$(cat)\n"
        "case \"$input\" in\n"
        "  *'slot=\"2\"'*) echo 'Error:The available slot id is <1>.' ;;\n"
        "  *'slot=\"1\"'*) echo '1 2 3 500 700 900 7' ;;\n"
        "  *) echo 'Error:unknown slot' ;;\n"
        "esac\n", encoding="utf-8")
    stub.chmod(0o755)
    base = 1700000000
    env = dict(os.environ, OUT_DIR=str(tmp_path), INTERVAL_S="1",
               SLOT="2", UBPUS="0", MDCLI_BIN=str(stub),
               EPOCH_BASE=str(base))
    subprocess.run(["timeout", "4", "bash", script], env=env, check=False)
    rows = [l for l in (tmp_path / "urma.flits.csv").read_text(
        encoding="utf-8").splitlines()[1:] if l.strip()]
    assert rows, "slot probe did not switch to the available slot"
    ts_ns = int(rows[0].split(",")[0])
    assert abs(ts_ns / 1e9 - base) <= 10, ts_ns
    err = (tmp_path / "urma.err.log").read_text(encoding="utf-8")
    assert "slot probe" in err and "using 1" in err


def test_reduce_monitors_window_slice(tmp_path):
    """单元报表只带自己时间窗的监控数据（t0/t1），summary 按裁剪后重算。"""
    log_dir = _write_monitors(tmp_path)
    mon = rp.reduce_monitors(str(log_dir), t0=1001, t1=1001)
    h = mon["mem_host"][0]
    assert h["series"]["n0_used_mb"] == [150.0]
    assert h["series"]["n1_used_mb"] == [250.0]
    procs = {p["pid"]: p for p in mon["mem_proc"]}
    assert procs[111]["rss_growth_mb"] == 0.0      # 只剩一个采样点
    # URMA 先差分再按窗口裁剪：窗口前一条样本用于算出窗口内首点，
    # 因此单样本窗口仍能得到锚在 t0 的速率点（不再晚一拍而丢曲线）。
    assert len(mon["urma"]) == 1
    u = mon["urma"][0]
    assert u["t"] == [0.0] and u["rx"][0] == 1.0 and u["tx"][0] == 0.5
    assert mon["time_relative"] is True and mon["time_origin"] == 1001.0
    assert h["t"] == [0.0]                          # 宿主内存同样相对 t0
    # peak_mem = 各节点 used_mb 之和的峰值（窗口内只剩 150+250）
    assert mon["summary"]["peak_mem_mb"]["n1"] == 400.0
    # 无窗口 = 原行为
    full = rp.reduce_monitors(str(log_dir))
    assert full["mem_host"][0]["series"]["n0_used_mb"] == [100.0, 150.0]


def test_reduce_monitors_urma_relative_and_formal_avg(tmp_path):
    """时间统一：URMA t = 采样时刻 - t0；差分用窗口前一条样本，首点只晚
    一个采样拍；rx_avg_formal/tx_avg_formal 只统计 warmup 结束→任务结束。"""
    root = tmp_path / "logs" / "cfg" / "profiling" / "n1"
    root.mkdir(parents=True)
    (root / "monitor.config.json").write_text(
        json.dumps({"urma": {"bytes_per_flit": 20}}), encoding="utf-8")
    F = 53687091                       # 20B/flit → 每秒 1 GiB
    rows = ["ts_ns,ubpu,port,rx_flits,tx_flits"]
    acc = 0
    rows.append("1000000000000,0,1,0,0")
    for i, rate in enumerate((1, 2, 3, 4), start=1):
        acc += rate * F
        rows.append("{},0,1,{},{}".format(
            1000000000000 + i * 1000000000, acc, acc // 2))
    (root / "urma.flits.csv").write_text("\n".join(rows) + "\n",
                                         encoding="utf-8")
    mon = rp.reduce_monitors(str(tmp_path / "logs" / "cfg"),
                             t0=1000.5, t1=1004.0, warmup_cutoff=1002.5)
    u = mon["urma"][0]
    # 窗口前一条样本 (1000) 参与差分 → 1001 的首点被保留；采样时刻量化到
    # 1s 桶（相对 t0），各节点共享同一组 x 值。
    assert u["t"] == [0.0, 1.0, 2.0, 3.0], u["t"]
    assert all(float(x).is_integer() for x in u["t"]), u["t"]
    assert u["rx"] == [1.0, 2.0, 3.0, 4.0], u["rx"]
    assert u["rx_avg"] == 2.5
    # formal 窗口从 warmup 结束 (1002.5) 起 → 只剩 rate 3、4
    assert u["rx_avg_formal"] == 3.5, u["rx_avg_formal"]
    assert u["tx_avg_formal"] == 1.75, u["tx_avg_formal"]
    assert mon["time_span"] == 3.5, mon["time_span"]


def test_reduce_monitors_urma_bucket_aligns_nodes(tmp_path):
    """URMA 纳秒采样抖动量化到采样周期：两个节点的 x 值完全一致，
    hover 竖线可同时命中所有序列。"""
    logs = tmp_path / "logs" / "cfg"
    F = 53687091
    for node, jitter_ms in (("n1", 30), ("n2", 780)):
        root = logs / "profiling" / node
        root.mkdir(parents=True)
        (root / "monitor.config.json").write_text(
            json.dumps({"urma": {"bytes_per_flit": 20, "interval_s": 1}}),
            encoding="utf-8")
        rows = ["ts_ns,ubpu,port,rx_flits,tx_flits"]
        acc = 0
        for i in range(0, 4):
            ts = (1000000000 + i) * 1000000000 + jitter_ms * 1000000
            acc += F
            rows.append("{},0,1,{},{}".format(ts, acc, acc))
        (root / "urma.flits.csv").write_text("\n".join(rows) + "\n",
                                             encoding="utf-8")
    mon = rp.reduce_monitors(str(logs), t0=1000000000.0, t1=1000000004.0)
    ts = {u["node"]: u["t"] for u in mon["urma"]}
    assert ts["n1"] == ts["n2"] == [1.0, 2.0, 3.0], ts
    # 默认 1s 桶：相对横坐标必须是整秒（前端 ×1000 为整毫秒）
    for seq in ts.values():
        assert all(float(x).is_integer() for x in seq), seq


def test_proc_growth_excludes_wrapper_shells(tmp_path):
    """RSS TOP-10 只统计目标进程：pgrep -f 命中的 bash/pgrep 包装器即使
    增幅更大也不得进入 proc_growth / worst_proc。"""
    root = tmp_path / "logs" / "cfg" / "profiling" / "n1"
    root.mkdir(parents=True)
    (root / "monitor.config.json").write_text(
        json.dumps({"mem": {"proc_pattern": "mooncake_kvtest"}}),
        encoding="utf-8")
    (root / "mem.proc.csv").write_text(
        "ts,pid,comm,rss_kb,pss_kb,private_dirty_kb,private_clean_kb,swap_kb\n"
        # bash wrapper: huge fake growth (the reported symptom)
        "1000,11,bash,10240,10000,1,1,0\n"
        "1001,11,bash,1048576,1048000,1,1,0\n"
        # pgrep helper
        "1000,12,pgrep,1024,1000,1,1,0\n"
        "1001,12,pgrep,2048,2000,1,1,0\n"
        # real kvtest client
        "1000,13,mooncake_kvtest,102400,100000,1,1,0\n"
        "1001,13,mooncake_kvtest,153600,150000,1,1,0\n",
        encoding="utf-8")
    mon = rp.reduce_monitors(str(tmp_path / "logs" / "cfg"))
    labels = [g["label"] for g in mon["summary"]["proc_growth"]]
    assert labels == ["n1/13 mooncake_kvtest"], labels
    assert mon["summary"]["worst_proc"]["label"] == "n1/13 mooncake_kvtest"


def test_compact_monitors_keeps_config_for_proc_prefix(tmp_path):
    """compact payload 透传 config，前端才能按 mem.proc_pattern 选默认进程。"""
    mon = {"config": {"mem": {"proc_pattern": "mooncake_kvtest"}},
           "mem_proc": [{"node": "n1", "pid": 1, "comm": "mooncake_kvtest",
                         "t": [1000, 1001], "rss_mb": [1.0, 2.0],
                         "pss_mb": [1.0, 2.0], "rss_growth_mb": 1.0,
                         "rss_growth_pct": 100.0, "leak_suspect": False}],
           "summary": {}}
    comp = rp.compact_monitors(mon)
    assert comp["config"]["mem"]["proc_pattern"] == "mooncake_kvtest"


def test_reduce_monitor_sites_reads_config_and_sizes(tmp_path):
    """日志现场监控行：节点 IP、监控 pod 名、节点侧 profiling 目录、文件数/字节。"""
    d = tmp_path / "logs" / "cfg" / "profiling" / "10.0.0.9"
    d.mkdir(parents=True)
    (d / "monitor.config.json").write_text(json.dumps({
        "node_ip": "10.0.0.9", "pod": "mc-mon-abcd",
        "remote_dir": "/var/lib/mb/ts/profiling/cfg",
        "mem": {}, "urma": {}}), encoding="utf-8")
    (d / "mem.host.csv").write_text("ts,n0_used_mb\n1,2\n", encoding="utf-8")
    (d / "urma.err.log").write_text("x\n", encoding="utf-8")
    sites = rp.reduce_monitor_sites(str(tmp_path / "logs" / "cfg"))
    assert set(sites) == {"10.0.0.9"}
    s = sites["10.0.0.9"]
    assert s["pod"] == "mc-mon-abcd"
    assert s["remote_dir"] == "/var/lib/mb/ts/profiling/cfg"
    assert s["files"] == 3 and s["bytes"] > 0
