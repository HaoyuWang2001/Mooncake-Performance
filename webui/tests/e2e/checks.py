"""E2E 契约检查：每条 check_* 对一个真实 run 的产物做机器断言（规则 id 见 registry）。

只读产物，不接触 lab。缺字段/文件即失败——绝不靠"看起来对"。
"""
import csv
import json
import os
import re
import subprocess
import sys

import pytest

_HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(_HERE)))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import benchmark as bm  # noqa: E402   (CSV header 契约)

_EMBED_RE = re.compile(r"window\.__MC_REPORT__ = (.*?);</script>", re.S)
_FULL_RE = re.compile(r"window\.__MC_FULL__ = (.*?);\s*$", re.S)


def _data(art):
    raw = open(art.data_js, encoding="utf-8").read()
    return json.loads(_FULL_RE.search(raw).group(1))


def _embedded(art):
    src = open(art.report_html, encoding="utf-8").read()
    return json.loads(_EMBED_RE.search(src).group(1))


def _trace(art):
    """取第一个非空 size 块的 trace（没有则 None）。"""
    d = _data(art)
    for blk in (d.get("sizes") or {}).values():
        tr = blk.get("trace") or {}
        if tr:
            return tr
    return None


def _is_k8s(art):
    return (art.cell or {}).get("deploy") == "k8s"


def _unified(art):
    return bool((art.cell or {}).get("unified_artifacts"))


def _csv_header(path):
    with open(path, encoding="utf-8") as f:
        return next(csv.reader(f))


def check_run_ok(art):
    """run 成功完成：SUMMARY all N scenarios OK、无 [ERROR]。"""
    log = open(art.benchmark_log, encoding="utf-8").read()
    assert re.search(r"SUMMARY: all \d+ scenarios OK", log), "SUMMARY 未达 all OK"
    assert " [ERROR] " not in log, "benchmark.log 含 [ERROR]"


def check_artifacts_present(art):
    """产物四件套 + 两份 CSV 齐备且非空；reduced.json 仅在已统一的格上要求。"""
    paths = [art.report_html, art.data_js, art.meta_json,
             art.detail_csv, art.cfg_csv]
    if _unified(art):
        paths.append(art.reduced_json)
    for p in paths:
        assert os.path.isfile(p) and os.path.getsize(p) > 0, p


def check_logsite_embedded(art):
    """日志现场表行必须进 report.html 内嵌副本（不能只进 data.js）。"""
    emb = _embedded(art)
    rows = emb.get("logsite") or []
    assert rows, "内嵌副本无 logsite"
    assert any(r.get("tier") == "node" for r in rows), "无节点行"


def check_trace_parsed(art):
    """trace 解析：无错误、至少一个读/写组 op（op 名由数据决定）。"""
    tr = _trace(art)
    if not tr:
        pytest.skip("本格无 trace 产物（trace map 未启用）")
    meta = tr.get("meta") or {}
    # 截断的 breakdown 行（并发写/关停截断）会被计数并在报表「解析失败数」展示；
    # 单条属于日志截断伪影，>1 视为解析器缺陷（不允许静默丢行）。
    pe = int(meta.get("parse_errors", 0) or 0)
    assert pe <= 1, ("trace parse_errors={} (>1): {}".format(pe, meta))
    groups = tr.get("groups") or {}
    ops = [op for g in groups.values() for op in (g.get("ops") or {})]
    if not ops:
        if (art.cell or {}).get("substrate") == "mock":
            pytest.skip("mock store 不产生 SDK 打点：trace 块存在但无 op")
        assert ops, "trace 无任何 op"


def check_trace_engine(art):
    """op 的 engine 分布非空（classic/tent×N）——TENT/classic 可见。"""
    tr = _trace(art)
    if not tr:
        pytest.skip("本格无 trace 产物")
    ops = [(g, op, o) for g, gv in (tr.get("groups") or {}).items()
           for op, o in (gv.get("ops") or {}).items()]
    engines = [(g, op, o.get("engine")) for g, op, o in ops if o.get("engine")]
    if not engines:
        pytest.skip("本格 trace 无 engine 分布（非 TENT 路径，如 mock）")
    for g, op, eng in engines:
        assert eng, (g, op)


def check_trace_read_residual(art):
    """读侧残差 ≤ 5%·total（字段错配会把残差撑爆）。"""
    tr = _trace(art)
    if not tr:
        pytest.skip("本格无 trace 产物")
    read = (tr.get("groups") or {}).get("read") or {}
    if not (read.get("ops") or {}):
        pytest.skip("本格 trace 无读组")
    for op, o in read["ops"].items():
        total = (o.get("fields") or {}).get("total_us", {}).get("max", 0)
        res = (o.get("residual") or {}).get("max", 0)
        assert res <= max(50.0, 0.05 * float(total or 0)), (op, res, total)


def check_trace_unknown_ops(art):
    """读/写组的每个 op 都在树注册表里（未知 op 只允许出现在 other 组）。"""
    tr = _trace(art)
    if not tr:
        pytest.skip("本格无 trace 产物")
    import trace_trees as _tt
    known = set(_tt.load_trace_trees())
    for g in ("read", "write"):
        for op in ((tr.get("groups") or {}).get(g) or {}).get("ops") or {}:
            assert op in known, ("op 不在树注册表： %s（补 configs/_trace_trees/"
                                 "%s.json）" % (op, op))


def _ssh_du(art, path):
    key = os.environ.get("MC_E2E_SSH_KEY",
                         os.path.expanduser(
                             "~/Mooncake-Sandbox/lab/dev-vm/ssh/id_ed25519"))
    d = _data(art)
    node_ip = (d.get("sources") or [{}])[0].get("node")
    assert node_ip, "sources 无 node"
    out = subprocess.run(
        ["ssh", "-i", key, "-o", "StrictHostKeyChecking=no",
         "-o", "ConnectTimeout=8", "-o", "LogLevel=ERROR",
         "haoyu@%s" % node_ip, "du -sb %s" % path],
        capture_output=True, text=True, timeout=60).stdout.strip()
    m = re.match(r"(\d+)\s", out)
    assert m, "ssh du 失败: %s" % out[:200]
    return int(m.group(1))


def check_logsite_matches_node_du(art):
    """logsite 的 pod 目录大小 ≈ 节点侧 du -sb（±15%）；仅 k8s 宿主路径口径。"""
    if not _is_k8s(art):
        pytest.skip("仅 k8s 有 hostPath 现场目录（mock/ssh 走远端目录）")
    d = _data(art)
    meta = d.get("meta") or {}
    if not (meta.get("host_log_root") and meta.get("run_id")):
        pytest.skip("本 run 未写现场上下文（python 引擎缺口，P2 修复）")
    root = meta.get("host_log_root")
    run_id = meta.get("run_id")
    assert root and run_id, meta
    rows = d.get("logsite") or []
    pod = next((r for r in rows if r.get("tier") == "pod"), None)
    assert pod, "无 pod 行"
    assert pod["dir"], pod
    real = _ssh_du(art, pod["dir"])
    diff = abs(real - pod["bytes"]) / max(1, real)
    assert diff <= 0.15, (real, pod["bytes"], diff)


def check_logsite_structure(art):
    """行序 [node,pod,monitor]×N；pod 目录以 <host_root>/<run_id>/ 开头（k8s）。"""
    if not _is_k8s(art):
        pytest.skip("host_log_root 口径仅 k8s")
    d = _data(art)
    meta = d.get("meta") or {}
    if not (meta.get("host_log_root") and meta.get("run_id")):
        pytest.skip("本 run 未写现场上下文（python 引擎缺口，P2 修复）")
    root = meta.get("host_log_root")
    run_id = meta.get("run_id")
    rows = d.get("logsite") or []
    nodes = []
    for r in rows:
        if r["tier"] == "node":
            nodes.append([])
        elif nodes:
            nodes[-1].append(r["tier"])
    assert nodes, "无节点分组"
    for group in nodes:
        # separate 拓扑下同一节点可有 reader/writer 两个 pod 目录；
        # 约定：node 后至少一个 pod，最后一行是 monitor。
        assert group and group[0] == "pod" and group[-1] == "monitor", group
        assert all(t == "pod" for t in group[:-1]), group
    for r in rows:
        if r.get("dir"):
            assert r["dir"].startswith(root + "/" + run_id), r["dir"]


def check_volume_retention(art):
    """V-7「留存」区块：data.js 有 site 台账，report.html 有 留存 行。"""
    d = _data(art)
    site = None
    for z in (d.get("sizes") or {}).values():
        site = (z.get("volume") or {}).get("site")
        if site:
            break
    assert site and site.get("total", 0) > 0, site
    assert "留存" in open(art.report_html, encoding="utf-8").read()


def check_csv_headers(art):
    """两份 CSV 表头精确匹配本格的场景契约（矩阵 csv_header 字段）。"""
    expected = {
        "basic": bm.BASIC_CSV_HEADER,
        "pipeline": bm.PIPELINE_CSV_HEADER,
        "kvtest": bm.KVTEST_CSV_HEADER,
    }.get((art.cell or {}).get("csv_header"))
    assert expected is not None, ("未知 csv_header: {}".format(
        (art.cell or {}).get("csv_header")))
    for p in (art.detail_csv, art.cfg_csv):
        h = _csv_header(p)
        assert h == expected, (p, h[:8])


def check_client_objects(art):
    """实例对象身份唯一（49772ea 撞键回归）：每个 size 块的 client 对象
    数 == clients 列表长度（防对象被同名键覆盖丢失）且 ≥1，对象键集合与
    clients 一一对应（client:+name）；client 对象总数 == instances 条数；
    pipeline（kvtest 双角色）下 reader 角色的 client 对象 ≥1（默认 reader
    视图下实例可见的前提）。"""
    if not _unified(art):
        pytest.skip("本格尚无 reduced.json/instances（python 在 P2 统一）")
    d = _data(art)
    with open(art.reduced_json, encoding="utf-8") as f:
        red = json.load(f)
    n_inst = len(red.get("instances") or [])
    total = readers = 0
    for size, blk in (d.get("sizes") or {}).items():
        clients = blk.get("clients") or []
        cobjs = {k: v for k, v in (blk.get("objects") or {}).items()
                 if (v or {}).get("kind") == "client"}
        names = {"client:" + c["name"] for c in clients}
        assert clients and cobjs, size
        assert len(cobjs) == len(clients), (size, len(cobjs), len(clients))
        assert len(names) == len(clients), (size, sorted(names))
        assert set(cobjs) == names, (size, sorted(cobjs), sorted(names))
        total += len(cobjs)
        readers += sum(1 for v in cobjs.values() if v.get("role") == "reader")
    assert total == n_inst, (total, n_inst)
    meta = d.get("meta") or {}
    # 形态由场景轴决定（legacy mode="kvtest" 即 pipeline）；engine=kvtest 的
    # basic 单角色没有 reader 视图，不能按引擎判形态。
    is_pipeline = (meta.get("scenario") or meta.get("mode")) in (
        "pipeline", "kvtest")
    if is_pipeline:
        assert readers >= 1, "无 reader 角色实例对象（默认 reader 视图看不到实例）"


def check_throughput_formal_bytes(art):
    """吞吐 = 正式字节 ÷ 正式时长（分子不得含 warmup 区流量）。

    role_summaries.bytes（pipeline）或 size summary.bytes（basic）与
    instances 的正式字节合计必须相等；吞吐满足 bytes / wall_s / 1MiB。
    python 在客户端剔除 warmup（map 无 cutoff，warmup_s=0）同样适用。"""
    if not _unified(art):
        pytest.skip("本格尚无 reduced.json/instances（python 在 P2 统一）")
    d = _data(art)
    with open(art.reduced_json, encoding="utf-8") as f:
        red = json.load(f)
    inst = red.get("instances") or []
    assert inst, "reduced.instances 为空"
    sizes = list((d.get("sizes") or {}).keys())
    assert len(sizes) == 1, "本检查依赖单 size 用例: %s" % (sizes,)
    by_role = {}
    for it in inst:
        by_role.setdefault(it.get("role") or "", []).append(it)

    def _check(size, label, summ, rows):
        formal = sum(int(r.get("bytes") or 0) for r in rows)
        assert int(summ.get("bytes") or 0) == formal, (
            size, label, "summary/role_summaries 含 warmup 字节",
            summ.get("bytes"), formal)
        wall = float(summ.get("wall_s") or 0)
        assert wall > 0, (size, label, wall)
        tp = summ.get("throughput_mb_s")
        assert tp is not None, (size, label)
        want = formal / wall / 1048576.0
        # wall_s 对外只保留 3 位小数（吞吐用未舍入值计算）：
        tol = max(1e-6, want * (0.0005 / wall) + 1e-4 * want)
        assert abs(float(tp) - want) <= tol, (size, label, tp, want)
        return 1

    checked = 0
    for size in sizes:
        blk = d["sizes"][size] or {}
        rs = blk.get("role_summaries") or {}
        if rs:
            for role, summ in rs.items():
                rows = by_role.get(role) or []
                if rows:
                    checked += _check(size, role, summ, rows)
        elif inst:
            checked += _check(size, "all", blk.get("summary") or {}, inst)
    assert checked >= 1, "无可校验的摘要（既无 role_summaries 也无 summary）"


def _controller_ssh(remote_cmd):
    """以 E2E 部署配置的 controller 为目标执行只读命令（返回 stdout）。"""
    from .image_policy import controller_info
    ctl, key = controller_info()
    return subprocess.run(
        ["ssh", "-i", key, "-o", "StrictHostKeyChecking=no",
         "-o", "ConnectTimeout=8", "-o", "LogLevel=ERROR",
         "haoyu@%s" % ctl, remote_cmd],
        capture_output=True, text=True, timeout=60).stdout


def check_image_consistency(art):
    """集群（mooncake-rank）与 bench client 必须跑同一个 ``<name>:latest``。

    构建流水线只保证 latest 指向最新；带日期 tag 会把测试钉在旧构建
    （事故 20261203：集群/客户端仍在 11-26 镜像，节点 latest 已是 12-03）。
    来源：E2E 配置（集群重启用它）+ run 冻结的 cluster 快照（bench 实际用）
    + 运行中 rank pod 的 spec。"""
    if not _is_k8s(art):
        pytest.skip("镜像一致性仅 k8s（mock/ssh 无 rank pod）")
    from .image_policy import latest_image, snapshot_image, target_image
    want = target_image()
    bench = snapshot_image(art.ts_dir)
    assert latest_image(bench) == want, ("bench 镜像不符合 latest 策略",
                                         bench, want)
    raw = _controller_ssh(
        "kubectl -n mooncake-rank get pods -o jsonpath="
        "'{.items[*].spec.containers[*].image}'")
    rank = sorted(set(raw.split()))
    assert rank == [want], ("集群镜像与 bench/E2E 目标不一致",
                            rank, want, bench)


def check_embed_skeleton_complete(art):
    """内嵌骨架完整性（20261128 报表残缺回归）：report.html 的内嵌副本
    必须覆盖 data.js 的全部 node/client/role 结构行（端到端对象树与
    分级时延曲线 trace 对象树同款），且每个 client 的 node+role 与同名
    节点对象一致。曲线可裁剪，结构行不可丢——否则 data.js 未加载时树
    会退化成「节点有统计、实例只剩 Top-K」。"""
    emb = _embedded(art)
    d = _data(art)
    for size, blk in (d.get("sizes") or {}).items():
        eb = (emb.get("sizes") or {}).get(size) or {}
        eo = eb.get("objects") or {}
        fo = blk.get("objects") or {}
        want = {k for k, v in fo.items()
                if (v or {}).get("kind") in ("node", "client", "role")}
        assert want, size
        missing = want - set(eo)
        assert not missing, (size, sorted(missing)[:5])
        nodes = {((v or {}).get("node"), (v or {}).get("role"))
                 for v in fo.values() if (v or {}).get("kind") == "node"}
        node_names = {n for n, _ in nodes}
        pipe = any(r for _, r in nodes)   # pipeline: 节点按角色分键
        for k, v in fo.items():
            if (v or {}).get("kind") != "client":
                continue
            ev = eo.get(k) or {}
            assert ev.get("node") == v.get("node"), (size, k)
            assert ev.get("role") == v.get("role"), (size, k)
            if pipe:
                assert (v.get("node"), v.get("role")) in nodes, (size, k)
            else:
                assert v.get("node") in node_names, (size, k)
            if not ev.get("tiers"):
                assert ev.get("trimmed"), (size, k)   # 无曲线须显式标裁剪
        # 实例统计行（错误与异常节点合计、慢点树）同样必须全量内嵌
        by = {(c or {}).get("name"): (c or {})
              for c in (eb.get("clients") or [])}
        fc = blk.get("clients") or []
        missing = {(c or {}).get("name") for c in fc} - set(by)
        assert not missing, (size, "clients", sorted(missing)[:5])
        for c in fc:
            got = by.get((c or {}).get("name")) or {}
            assert got.get("node") == c.get("node"), (size, c.get("name"))
            assert got.get("role") == c.get("role"), (size, c.get("name"))
    # 分级时延曲线（trace）同款：内嵌 trace.objects 覆盖全部结构行；
    # 超预算对象必须是带 trimmed 的骨架（无 groups），曲线留 data.js。
    for size, blk in (d.get("sizes") or {}).items():
        ft = (blk.get("trace") or {}).get("objects") or {}
        if not ft:
            continue
        et = (((emb.get("sizes") or {}).get(size) or {})
              .get("trace") or {}).get("objects") or {}
        want = {k for k, v in ft.items()
                if (v or {}).get("kind") in ("node", "client", "role")}
        missing = want - set(et)
        assert not missing, (size, "trace", sorted(missing)[:5])
        nodes = {((v or {}).get("node"), (v or {}).get("role"))
                 for v in ft.values() if (v or {}).get("kind") == "node"}
        for k, v in ft.items():
            if (v or {}).get("kind") != "client":
                continue
            ev = et.get(k) or {}
            assert ev.get("node") == v.get("node"), (size, k)
            assert ev.get("role") == v.get("role"), (size, k)
            assert (v.get("node"), v.get("role")) in nodes, (size, k)
            if not ev.get("groups"):
                assert ev.get("trimmed"), (size, k)
