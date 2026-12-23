#!/usr/bin/env python3
"""格（cell）测试支撑库：合成原始输入 + 真实 map/reduce/render 链路 + 共享断言。

设计（Q9/Q24/Q35）：
- 断言只写一次，由 8 格参数化复用；
- 合成夹具确定性（固定 epoch / 固定时钟），golden 逐字节比对；
- 引擎差异只允许出现在「原始输入构造器」与「map 适配」里，下游完全一致。
"""
import csv
import hashlib
import importlib.util
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import benchmark as bm   # noqa: E402
import logstats as ls    # noqa: E402
import report as rp      # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
MATRIX_PATH = os.path.join(HERE, "matrix.json")
GOLDEN_DIR = os.path.join(HERE, "golden")
ECHARTS = os.path.join(ROOT, "webui", "web", "vendor", "echarts.min.js")

DS = "8MB"
START = 1763596800.0       # 固定 epoch（桶/分位断言稳定）
WARM = 2.0
FIXED_CLOCK = "2026-01-01 00:00:00"


def matrix():
    with open(MATRIX_PATH, encoding="utf-8") as f:
        return json.load(f)["cells"]


# ---------------------------------------------------------------- assertions

STATS_TOP_KEYS = {
    "meta", "global", "histogram", "ops", "summaries", "seconds", "errors",
    "error_excerpt", "error_excerpt_status", "slowest", "anomalies",
    "abnormal", "outliers",
}
STATS_GLOBAL_KEYS = {
    "total", "ok", "fail", "avg_ms", "min_ms", "max_ms",
    "p50_ms", "p90_ms", "p95_ms", "p99_ms", "p999_ms", "p9999_ms",
}


def assert_stats_schema(st):
    """两引擎 map 产物（stats.json）必须是同一 schema（下游一致的前提）。"""
    missing = STATS_TOP_KEYS - set(st)
    assert not missing, "stats 缺顶层键: {}".format(sorted(missing))
    g = st.get("global") or {}
    missing = STATS_GLOBAL_KEYS - set(g)
    assert not missing, "stats.global 缺键: {}".format(sorted(missing))
    meta = st.get("meta") or {}
    assert meta.get("rows"), "stats.meta.rows 缺失"
    assert "ts_from" in meta and "ts_to" in meta, "stats.meta 时间窗口缺失"


def assert_unified_reduced(data):
    """统一 reduce 契约：hist+digest 尾部、instances 块、无 pending。"""
    assert data.get("sizes"), "reduced 缺 sizes"
    blk = data["sizes"][DS]
    assert blk.get("pct_method") == "hist+digest", blk.get("pct_method")
    assert data.get("instances"), "reduced 缺 instances（CSV 的逐实例来源）"
    assert "_digest_pending" not in data, "finalize 后仍残留 _digest_pending"
    for role in ("writer", "reader"):
        rs = (blk.get("role_summaries") or {}).get(role)
        if rs:
            assert rs.get("pct_method") == "hist+digest", role
            assert rs.get("p99_ms") is not None, role


# ------------------------------------------------------------------ fixtures

def _write_log(path, rows, summary):
    with open(path, "w", encoding="utf-8") as f:
        f.write("".join(rows))
        f.write("SUMMARY\t{}\n".format(json.dumps(summary)))


def python_stats(logdir, stem, role, ds=DS, node="n1", n=40, lat=1.0):
    """写 python 引擎的原始 RESULT 日志并跑真实 map，返回 stats.json 路径。"""
    rows = []
    for i in range(n):
        t = "2026-11-12 10:00:{:02d}.{:06d}".format(i % 4, i * 1000)
        v = lat + i * 0.01
        if role == "reader":
            rows.append("RESULT\t{}\tpipeline_read\tk{}\t{:.4f}\tOK\t0.5\t10\n"
                        .format(t, i, v))
        elif role == "writer":
            rows.append("RESULT\t{}\tpipeline_write\tk{}\t{:.4f}\tOK\t10\n"
                        .format(t, i, v))
        else:
            rows.append("RESULT\t{}\tput\tk{}\t{:.4f}\tOK\n".format(t, i, v))
    p = os.path.join(logdir, stem + ".log")
    _write_log(p, rows, {
        "mode": ("benchmark" if role == "client" else "pipeline_" + role),
        "wall_s": 10.0, "bytes": 4096,
        "max_depth": (3 if role == "reader" else 0),
        "start_ts": START,
    })
    op = ("pipeline_read" if role == "reader" else
          "pipeline_write" if role == "writer" else "put")
    st, cs = ls.python_map_instance(p, role=role, op=op, node=node,
                                    size=ds, digest_k=24)
    with open(p + ".stats.json", "w", encoding="utf-8") as f:
        json.dump(st, f)
    with open(p + ".csvstats.json", "w", encoding="utf-8") as f:
        json.dump(cs, f)
    os.remove(p)
    return p + ".stats.json"


def _kvtest_instance(tmp, iid, role, lats, ds=DS, verify=0, qw=None):
    inst_dir = os.path.join(tmp, "{}_i{}_p{}".format(role, iid, 9100 + iid))
    os.makedirs(inst_dir, exist_ok=True)
    base = "case.i{}_p{}.kvtest_{}".format(iid, 9100 + iid, ds)
    samples = os.path.join(inst_dir, base + ".samples.csv")
    op = "upsert_from" if role == "writer" else "get_buffer"
    with open(samples, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["elapsed_us", "instance_id", "operation",
                    "request_index", "latency_ms", "status", "bytes"])
        for i, lat in enumerate(lats):
            w.writerow([int((WARM + i * 0.2) * 1e6), iid, op, i, lat,
                        "OK", 8388608])
    ops = {op: {"count": len(lats), "total": len(lats),
                "success": len(lats), "failure": 0,
                "bytes": len(lats) * 8388608}}
    if qw:
        n = int(qw.get("count") or qw.get("total") or 1)
        ops["notify_queue_wait"] = dict(
            qw, count=n, total=n, success=n, failure=0, bytes=0)
    summary = os.path.join(inst_dir, base + ".summary.json")
    with open(summary, "w", encoding="utf-8") as f:
        json.dump({"instance_id": iid, "elapsed_seconds": 10.0,
                   "verify_failures": verify, "operations": ops}, f)
    with open(os.path.join(inst_dir, "case.log"), "w") as f:
        f.write("x" * 128)
    return inst_dir, base, samples, summary


def kvtest_products(tmp, scenario="pipeline"):
    """kvtest 原始 CSV+summary → 真实 pod map（stats + csvstats）。"""
    prods = []
    specs = ([("writer", [1.0, 2.0, 3.0]), ("reader", [4.0, 5.0])]
             if scenario == "pipeline" else [("client", [1.0, 2.0])])
    for iid, (role, lats) in enumerate(specs):
        inst_dir, base, samples, summary = _kvtest_instance(
            tmp, iid, role, lats, verify=(3 if role == "reader" else 0),
            qw=({"avg_ms": 0.5, "max_ms": 1.5} if role == "reader" else None))
        pod = "pod-{}".format(iid)
        node_path = ("/var/lib/mooncake-bench/20260101-0001/{}/{}_{}_p{}/"
                     "{}.stats.json.gz".format(pod, role, iid, 9100 + iid, base))
        stats, csvstats = ls.kvtest_map_instance(
            samples, summary, role, node="10.0.0.{}".format(iid + 1),
            pod=pod, size=DS, start_epoch=START, warmup_s=WARM, digest_k=24,
            remote_path=node_path, iid=iid, instance_dir=inst_dir)
        paths = {}
        for key, doc, name in (("stats", stats, ".stats.json"),
                               ("csvstats", csvstats, ".csvstats.json")):
            path = os.path.join(inst_dir, base + name)
            with open(path, "w", encoding="utf-8") as f:
                json.dump(doc, f)
            paths[key] = path
        paths.update({"iid": iid, "role": role, "base": base,
                      "node": "10.0.0.{}".format(iid + 1), "pod": pod})
        prods.append(paths)
    return prods


def kvtest_partial(tmp, products, cfg_meta):
    path = os.path.join(ROOT, "scripts", "kvtest_partial_reduce.py")
    spec = importlib.util.spec_from_file_location("kvtest_partial_reduce", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    instances = [{"iid": int(p["iid"]), "node": p["node"], "pod": p["pod"],
                  "role": p["role"], "size": DS,
                  "stats": os.path.relpath(p["stats"], tmp),
                  "csvstats": os.path.relpath(p["csvstats"], tmp),
                  "trace": None} for p in products]
    out = os.path.join(tmp, "report", DS, "partial.json.gz")
    mod.run({"dir": tmp, "out": out, "ds": DS,
             "meta": cfg_meta, "instances": instances})
    return out


def kvtest_basic_cfg():
    cfg = kvtest_cfg()
    cfg.update({"scenario": "basic", "work_mode": "put", "operation": "put"})
    for key in ("writer", "reader", "client",
                "writer_and_reader_in_one_pod"):
        cfg.pop(key, None)               # basic 单角色无拓扑块
    cfg.update({
        "client_node": "n1",
        "params": [{"num_clients": 1, "num_threads": 4}],
        "kvtest": {"port_base": 9101, "local_port_base": 12345},
        "_writer_count": 1,
        "_reader_count": 0,
    })
    return cfg


def kvtest_cfg():
    return {
        "scenario": "pipeline", "engine": "kvtest", "work_mode": "rank",
        "writer_and_reader_in_one_pod": True,
        "protocol": "ub",
        "data_size": [DS], "duration": 10, "base_qps": 105,
        "qps_multiple": 1, "batch_size": 1, "notify_count": 10,
        "writer": {"operation": "upsert_from", "num_threads": 1,
                   "notify_threads": 10},
        "reader": {"operation": "get_buffer", "num_threads": 4},
        "_kvtest_start_epochs": {DS: START},
        "_kvtest_warmup_duration": WARM,
        "_kvtest_nodes": 2,
        "_kvtest_iid_nodes": {"0": "nodeA", "1": "nodeB"},
        "_kvtest_iid_pods": {"0": "pod-a", "1": "pod-b"},
        "_kvtest_key_pool": {DS: 256},
        "_writer_count": 2, "_reader_count": 2,
        "_kvtest_digest_k": 24,
    }


class _FixedTime(object):
    def strftime(self, _fmt, *_a):
        return FIXED_CLOCK


def _freeze_clock(monkeypatch):
    # report.py 在编排机内有两份实例（直连 import + _report_module 的
    # "mc_report"），只有 stdlib time 是共享的；冻结它即可覆盖两者。
    monkeypatch.setattr(rp.time, "strftime", _FixedTime().strftime)


def render_fixed(data, out_dir, monkeypatch):
    _freeze_clock(monkeypatch)
    return rp.render_scenario(data, out_dir, ECHARTS)


def run_cell(cell, tmp, monkeypatch):
    """把一格跑到「报告产物」为止（今天的真实链路，不依赖集群）。

    返回 dict：engine/scenario/deploy、stats 产物列表、csvstats 列表、
    partial / reduced（kvtest 才有）、data（渲染所用数据）、html/datajs。
    """
    tmp = str(tmp)
    engine, scenario = cell["engine"], cell["scenario"]
    if engine == "python":
        unit = "c1_t2_" + DS if scenario == "basic" else DS
        if scenario == "basic":
            stats = [python_stats(tmp, "demo.benchmark_c1_t2_" + DS, "client")]
        else:
            rt = 2
            stats = [
                python_stats(tmp, "rank.benchmark_c1_t{}_8MB.writer_n1_w1"
                             .format(rt), "writer"),
                python_stats(tmp, "rank.benchmark_c1_t{}_8MB.reader_n1_r0_p9201"
                             .format(rt), "reader"),
            ]
        meta = {"config": "cell-" + cell["id"], "scenario": scenario,
                "engine": "python", "deploy": cell["deploy"],
                "unit": unit, "protocol": "tcp"}
        data = bm._python_unit_reduce(
            tmp, {"name": unit, "size": DS, "paths": stats}, meta)
        with open(os.path.join(tmp, "report", unit, "meta.json"), "w",
                  encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False)
        html, datajs = render_fixed(data, os.path.join(tmp, "report", unit),
                                    monkeypatch)
        return {"cell": cell, "stats": stats,
                "csvstats": [s[:-len(".stats.json")] + ".csvstats.json"
                             for s in stats],
                "partial": os.path.join(tmp, "report", unit,
                                        "partial.json.gz"),
                "reduced": os.path.join(tmp, "report", unit, "reduced.json"),
                "data": data, "html": html, "datajs": datajs, "unit": unit}

    prods = kvtest_products(tmp, scenario)
    cfg = kvtest_basic_cfg() if scenario == "basic" else kvtest_cfg()
    meta = {"config": "cell-" + cell["id"], "mode": scenario,
            "scenario": scenario, "engine": "kvtest",
            "unit": DS, "run_id": "20260101-0001",
            "host_log_root": "/var/lib/mooncake-bench"}
    if scenario == "basic":
        meta["deploy"] = cell["deploy"]
    partial = kvtest_partial(tmp, prods, meta)
    bm._kvtest_finalize_stage(tmp)
    red = os.path.join(tmp, "report", DS, "reduced.json")
    with open(red, encoding="utf-8") as f:
        data = json.load(f)
    monkeypatch.setattr(rp.time, "strftime", _FixedTime().strftime)
    written = bm._kvtest_render_stage(cfg, tmp, _kvtest_args())
    return {"cell": cell, "stats": [p["stats"] for p in prods],
            "csvstats": [p["csvstats"] for p in prods],
            "partial": partial, "reduced": red, "data": data,
            "html": written[0],
            "datajs": os.path.join(tmp, "report", DS, "data.js"),
            "unit": DS}


def _kvtest_args():
    from types import SimpleNamespace
    return SimpleNamespace(dry_run=False, png=False, pull_raw_logs=False,
                           keep_intermediates=False, no_report=False,
                           cluster=None, global_cfg=None, profile=None,
                           mode="ssh")


# -------------------------------------------------------------------- golden

def _tmp_forms(tmp):
    tmp = str(tmp)
    forms = {tmp}
    try:
        forms.add(os.path.relpath(tmp, ROOT))
    except ValueError:
        pass
    return sorted(forms, key=len, reverse=True)


def _canonical(obj, tmp=None):
    text = json.dumps(obj, ensure_ascii=False, sort_keys=True)
    for form in _tmp_forms(tmp) if tmp else ():
        text = text.replace(form, "__TMP__")
    return json.loads(text)


def _normalize_text(path, tmp):
    with open(path, encoding="utf-8") as f:
        text = f.read()
    try:
        with open(ECHARTS, encoding="utf-8") as f:
            vendor = f.read()
        text = text.replace(vendor, "__ECHARTS__")
    except OSError:
        pass
    for form in _tmp_forms(tmp):
        text = text.replace(form, "__TMP__")
    # 报表体积自引用（volume_out.report_html = 自身文件字节数）会随临时路径
    # 长度变化；与视觉无关，归一化后再算哈希。
    text = re.sub(r'"volume_out":\{"data_js":\d+,"report_html":\d+\}',
                  '"volume_out":{"data_js":0,"report_html":0}', text)
    # partial.json.gz 的字节数随 gzip 头/时间戳有 ±1 字节噪声；与口径无关。
    text = re.sub(r'"pulled_bytes":\d+', '"pulled_bytes":0', text)
    text = re.sub(r'"raw_to_pulled":-?[0-9.]+', '"raw_to_pulled":0', text)
    return text


def digest(path, tmp):
    return hashlib.sha256(_normalize_text(path, tmp).encode("utf-8")).hexdigest()


def _first_diffs(want, got, path="", out=None, limit=8):
    out = out if out is not None else []
    if len(out) >= limit:
        return out
    if type(want) != type(got):
        out.append("{}: type {} != {}".format(path, type(want).__name__,
                                               type(got).__name__))
        return out
    if isinstance(want, dict):
        for key in sorted(set(want) | set(got)):
            if key not in want or key not in got:
                out.append("{}/{}: key only in {}".format(
                    path, key, "want" if key in want else "got"))
                continue
            _first_diffs(want[key], got[key], path + "/" + str(key), out, limit)
            if len(out) >= limit:
                return out
    elif isinstance(want, list):
        if len(want) != len(got):
            out.append("{}: len {} != {}".format(path, len(want), len(got)))
            return out
        for i, (a, b) in enumerate(zip(want, got)):
            _first_diffs(a, b, path + "[{}]".format(i), out, limit)
            if len(out) >= limit:
                return out
    elif want != got:
        out.append("{}: {!r} != {!r}".format(path, want, got))
    return out


def golden_compare(name, payload):
    path = os.path.join(GOLDEN_DIR, name + ".json")
    if os.environ.get("MC_CELLS_RECORD") == "1":
        os.makedirs(GOLDEN_DIR, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1, sort_keys=True)
            f.write("\n")
        return
    assert os.path.isfile(path), (
        "缺少 golden：{}（用 MC_CELLS_RECORD=1 生成）".format(name))
    with open(path, encoding="utf-8") as f:
        want = json.load(f)
    if payload != want:
        raise AssertionError("golden 漂移：{}\n  {}".format(
            name, "\n  ".join(_first_diffs(want, payload))))


def golden_payload(out, tmp):
    data = _canonical(out["data"], tmp)
    for blk in (data.get("sizes") or {}).values():
        vol = blk.get("volume") or {}
        if vol.get("reduce"):
            vol["reduce"]["pulled_bytes"] = 0
        if vol.get("ratio"):
            vol["ratio"]["raw_to_pulled"] = 0
    return {
        "data": data,
        "html_sha256": digest(out["html"], tmp),
        "datajs_sha256": digest(out["datajs"], tmp),
    }


# ----------------------------------------------------------------------- csv

def basic_csv_cfg(name="demo"):
    return {
        "scenario": "basic", "operation": "put", "protocol": "tcp",
        "work_mode": "put", "data_size": [DS], "duration": 10,
        "warmup": {"duration": 0},
        "params": [{"num_clients": 1, "num_threads": 2}],
        "batch_size": 1, "key_count": 100, "target_qps": 0,
        "client_node": "n1", "_primary_node": "n1",
    }


def pipeline_csv_cfg():
    return {
        "scenario": "pipeline", "protocol": "ub", "work_mode": "rank",
        "data_size": [DS], "batch_size": 1, "duration": 10,
        "warmup": {"duration": 0}, "notify_count": 1,
        "base_qps": 10, "qps_multiple": 1,
        "writer": {"num_threads": 1, "notify_threads": 1,
                   "port_base": 9101},
        "reader": {"num_threads": 2, "port_base": 9201},
        "_writer_count": 1, "_reader_count": 1, "_key_space": {DS: 1000},
    }


def csv_header(logdir, cfg_path):
    name = os.path.splitext(os.path.basename(cfg_path))[0]
    path = os.path.join(logdir, name + ".csv")
    with open(path, encoding="utf-8") as f:
        return f.readline().strip().split(",")
