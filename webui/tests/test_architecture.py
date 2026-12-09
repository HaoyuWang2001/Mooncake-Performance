#!/usr/bin/env python3
"""架构适应度测试（Q1）——重构前「按预期失败」，目标态转绿后移除 xfail 标记。

约定：
- `xfail(strict=True)` = 目标架构尚未落地；一旦落地（测试通过）会以 xpass 报错，
  强制在同一批次移除标记。
- 关键字普查棘轮（green）：变体名出现行数只减不增，基线见
  `webui/tests/architecture_baseline.json`；每个阶段把基线调低，禁止调高。

变体名（三个正交维度）：
  engine   ∈ {python, kvtest}
  scenario ∈ {basic, pipeline}
  deploy   ∈ {k8s, ssh}
"""
import ast
import json
import os
import re
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PKG = os.path.join(ROOT, "moonperf")
BASELINE = os.path.join(ROOT, "webui", "tests", "architecture_baseline.json")

ENGINE_NAMES = {"python", "kvtest"}
SCENARIO_NAMES = {"basic", "pipeline"}
DEPLOY_NAMES = {"k8s", "ssh"}
ALL_VARIANTS = ENGINE_NAMES | SCENARIO_NAMES | DEPLOY_NAMES

ALL_CELLS = {(e, s, d)
             for e in ("python", "kvtest")
             for s in ("basic", "pipeline")
             for d in ("k8s", "ssh")}
# P6 之前 kvtest×basic 没有 runner（Q16）；补齐后本集合变为空。
UNSUPPORTED_CELLS = set()

CENSUS_FILES = [
    "benchmark.py",
    "utils.py",
    "scripts/report.py",
    "scripts/logstats.py",
    "webui/backend/runmgr.py",
    "scripts/mooncake_benchmark_client.py",
]
CENSUS_KEYS = ["kvtest", "pipeline", "basic", "k8s", "pod", "ssh", "engine",
               "scenario", "dual"]


def _py_files(base):
    if not os.path.isdir(base):
        return
    for dirpath, _dirs, files in os.walk(base):
        for name in sorted(files):
            if name.endswith(".py"):
                yield os.path.join(dirpath, name)


def _rel(path):
    return os.path.relpath(path, ROOT).replace(os.sep, "/")


def _imports(path):
    """模块内全部 import 目标（相对导入解析成绝对包名）。"""
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out.extend(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if node.level:
                pkg = os.path.dirname(_rel(path)).replace("/", ".")
                parts = [p for p in pkg.split(".") if p]
                up = node.level - 1
                if up:
                    parts = parts[:-up] if up <= len(parts) else []
                mod = ".".join(parts + ([mod] if mod else []))
            out.append(mod)
    return out


def _variant_tokens(path):
    """AST 中的变体名字面量/标识符（跳过文档字符串与注释）。"""
    tree = ast.parse(open(path, encoding="utf-8").read(), filename=path)
    docstrings = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef,
                             ast.AsyncFunctionDef, ast.ClassDef)):
            body = getattr(node, "body", [])
            if (body and isinstance(body[0], ast.Expr)
                    and isinstance(body[0].value, ast.Constant)
                    and isinstance(body[0].value.value, str)):
                docstrings.add(id(body[0].value))
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in ALL_VARIANTS:
            found.add(node.id)
        elif isinstance(node, ast.Attribute) and node.attr in ALL_VARIANTS:
            found.add(node.attr)
        elif (isinstance(node, ast.Constant) and isinstance(node.value, str)
              and id(node) not in docstrings and node.value in ALL_VARIANTS):
            found.add(node.value)
    return found


def _census():
    out = {}
    for rel in CENSUS_FILES:
        path = os.path.join(ROOT, rel)
        if not os.path.isfile(path):
            out[rel] = {k: 0 for k in CENSUS_KEYS}
            continue
        lines = open(path, encoding="utf-8", errors="replace").read().splitlines()
        out[rel] = {k: sum(1 for ln in lines if k in ln.lower())
                    for k in CENSUS_KEYS}
    return out


def test_architecture_census_ratchet():
    """变体名出现行数只减不增（解耦单向前进）。基线在 json，阶段内只许调低。"""
    base = json.load(open(BASELINE, encoding="utf-8"))
    cur = _census()
    problems = []
    for rel, keys in base.items():
        for key, before in keys.items():
            now = cur.get(rel, {}).get(key, 0)
            if now > before:
                problems.append("{}: {} {} > {}".format(rel, key, now, before))
    assert not problems, (
        "变体名出现次数增加（解耦只能单向前进）：\n" + "\n".join(problems))


def test_architecture_package_layout():
    """目标包布局 + 唯一格注册表（8 格，supported/unsupported 显式）。"""
    assert os.path.isdir(PKG), "moonperf/ 尚未创建"
    for sub in ("core", "artifacts",
                "engines/python", "engines/kvtest",
                "scenarios/basic", "scenarios/pipeline",
                "deployments/k8s", "deployments/ssh"):
        assert os.path.isdir(os.path.join(PKG, *sub.split("/"))), sub
    reg_path = os.path.join(PKG, "registry.py")
    assert os.path.isfile(reg_path), "moonperf/registry.py 尚未创建"
    if ROOT not in sys.path:
        sys.path.insert(0, ROOT)
    import moonperf.registry as reg
    cells = getattr(reg, "CELLS", None)
    assert isinstance(cells, dict), "moonperf.registry.CELLS 必须是 dict"
    assert set(cells) == ALL_CELLS, sorted(set(cells) ^ ALL_CELLS)
    unsupported = set()
    for key, spec in cells.items():
        supported = (spec.get("supported") if isinstance(spec, dict)
                     else getattr(spec, "supported", None))
        assert supported is not None, key
        if not supported:
            unsupported.add(key)
    assert unsupported == UNSUPPORTED_CELLS, (
        "unsupported 集合应为 {}，实际 {}".format(
            sorted(UNSUPPORTED_CELLS), sorted(unsupported)))


def test_architecture_import_boundaries():
    """导入方向：engines 不依赖 deployments/scenarios；scenarios 不依赖 engines；
    deployments 不依赖 engines/scenarios；core 只依赖端口，不依赖任何变体。"""
    assert os.path.isdir(PKG), "moonperf/ 尚未创建"
    edge = {
        "engines": ["moonperf.deployments", "moonperf.scenarios"],
        "scenarios": ["moonperf.engines", "moonperf.deployments"],
        "deployments": ["moonperf.engines", "moonperf.scenarios"],
        "core": ["moonperf.engines", "moonperf.scenarios",
                 "moonperf.deployments"],
    }
    bad = []
    for part, forbidden in edge.items():
        for path in _py_files(os.path.join(PKG, part)):
            for mod in _imports(path):
                if any(mod == f or mod.startswith(f + ".")
                       for f in forbidden):
                    bad.append((_rel(path), mod))
    assert not bad, "跨越导入边界：\n" + "\n".join(
        "{} -> {}".format(p, m) for p, m in bad)


def test_architecture_census_package_zero():
    """包内不得出现他维度的变体名（core 零变体名，scenarios 零引擎名，
    engines 零部署名，deployments 零引擎/场景名）。"""
    assert os.path.isdir(PKG), "moonperf/ 尚未创建"
    rules = {
        "core": ALL_VARIANTS,
        "scenarios": ENGINE_NAMES,
        "engines": DEPLOY_NAMES,
        "deployments": ENGINE_NAMES | SCENARIO_NAMES,
    }
    bad = []
    for part, forbidden in rules.items():
        for path in _py_files(os.path.join(PKG, part)):
            hit = sorted(_variant_tokens(path) & forbidden)
            if hit:
                bad.append((_rel(path), hit))
    assert not bad, "包内出现他维度变体名：\n" + "\n".join(
        "{}: {}".format(p, h) for p, h in bad)


# execution/ 重塑面的轴纯度：scenario 零引擎/部署名、engine 零场景/部署名、
# deploy 零引擎/场景名；runner/outcome 零变体名。cells/__init__ 是装配点，豁免。
EXECUTION_PURITY = {
    "execution/scenario.py": ENGINE_NAMES | DEPLOY_NAMES,
    "execution/engine.py": SCENARIO_NAMES | DEPLOY_NAMES,
    "execution/deploy.py": ENGINE_NAMES | SCENARIO_NAMES,
    "execution/runner.py": ALL_VARIANTS,
    "execution/outcome.py": ALL_VARIANTS,
}


def test_execution_axis_purity():
    """execution/ 三轴互盲：各轴文件不得出现他轴变体名（装配点除外）。"""
    assert os.path.isdir(PKG), "moonperf/ 尚未创建"
    bad = []
    for rel, forbidden in EXECUTION_PURITY.items():
        path = os.path.join(PKG, *rel.split("/"))
        assert os.path.isfile(path), rel
        hit = sorted(_variant_tokens(path) & forbidden)
        if hit:
            bad.append((rel, hit))
    assert not bad, "execution/ 轴纯度违规：\n" + "\n".join(
        "{}: {}".format(r, h) for r, h in bad)


def test_report_no_engine_comparison():
    """渲染层对 meta.engine 只允许一次透传读取（副标题徽记），禁止比较。"""
    src = open(os.path.join(ROOT, "scripts", "report.py"),
               encoding="utf-8").read()
    # 只禁止「引擎身份」参与分叉：mode==='kvtest' 是旧产物的形态归一化，
    # 与 meta.engine 无关（P5 清理）。
    bad = re.findall(r'(?:"engine"|\.engine|\bengine\b)[^\n]{0,60}(?:===|!==|==|!=)',
                     src)
    assert not bad, "渲染层存在按引擎分叉：\n" + "\n".join(bad[:10])
    assert '"引擎 "' in src, "副标题引擎徽记丢失"


def test_report_templates_exactly_two():
    """模板清单恰好 {basic, pipeline}，deploy 不参与模板选择。"""
    scripts = os.path.join(ROOT, "scripts")
    if scripts not in sys.path:
        sys.path.insert(0, scripts)
    import report as rp
    tpl = getattr(rp, "TEMPLATES", None)
    assert isinstance(tpl, dict), "report.TEMPLATES 必须是 dict"
    assert set(tpl) == {"basic", "pipeline"}, sorted(set(tpl))
    for name, manifest in tpl.items():
        assert isinstance(manifest, list) and manifest, name
    blob = json.dumps(tpl, ensure_ascii=False)
    assert "kvtest" not in blob and "python" not in blob, "模板清单不得含引擎名"
