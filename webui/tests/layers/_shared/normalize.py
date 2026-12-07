#!/usr/bin/env python3
"""层测试 golden 归一化（与 cells 同口径；cells 原实现不动）。

从 ``webui/tests/cells/cell_support.py`` 复制（L0）：两套 golden 的噪声
归一化必须一致，否则同一产物在 cells 与 layers 下会得出不同 sha256。
改口径时两边同步。

重录：``MC_LAYERS_RECORD=1``。
"""
import hashlib
import json
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))))
ECHARTS = os.path.join(ROOT, "webui", "web", "vendor", "echarts.min.js")
GOLDEN_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "golden")


def tmp_forms(tmp):
    tmp = str(tmp)
    forms = {tmp}
    try:
        forms.add(os.path.relpath(tmp, ROOT))
    except ValueError:
        pass
    return sorted(forms, key=len, reverse=True)


def canonical(obj, tmp=None):
    text = json.dumps(obj, ensure_ascii=False, sort_keys=True)
    for form in tmp_forms(tmp) if tmp else ():
        text = text.replace(form, "__TMP__")
    return json.loads(text)


def normalize_text(path, tmp):
    with open(path, encoding="utf-8") as f:
        text = f.read()
    try:
        with open(ECHARTS, encoding="utf-8") as f:
            vendor = f.read()
        text = text.replace(vendor, "__ECHARTS__")
    except OSError:
        pass
    for form in tmp_forms(tmp):
        text = text.replace(form, "__TMP__")
    # 报表体积自引用（volume_out.report_html = 自身文件字节数）随临时路径
    # 长度变化；与视觉无关，归一化后再算哈希（与 cells 一致）。
    text = re.sub(r'"volume_out":\{"data_js":\d+,"report_html":\d+\}',
                  '"volume_out":{"data_js":0,"report_html":0}', text)
    # partial.json.gz 的字节数随 gzip 头/时间戳有 ±1 字节噪声；与口径无关。
    text = re.sub(r'"pulled_bytes":\d+', '"pulled_bytes":0', text)
    text = re.sub(r'"raw_to_pulled":-?[0-9.]+', '"raw_to_pulled":0', text)
    return text


def digest(path, tmp):
    return hashlib.sha256(normalize_text(path, tmp).encode("utf-8")).hexdigest()


def first_diffs(want, got, path="", out=None, limit=8):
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
            first_diffs(want[key], got[key], path + "/" + str(key), out, limit)
            if len(out) >= limit:
                return out
    elif isinstance(want, list):
        if len(want) != len(got):
            out.append("{}: len {} != {}".format(path, len(want), len(got)))
            return out
        for i, (a, b) in enumerate(zip(want, got)):
            first_diffs(a, b, path + "[{}]".format(i), out, limit)
            if len(out) >= limit:
                return out
    elif want != got:
        out.append("{}: {!r} != {!r}".format(path, want, got))
    return out


def golden_compare(name, payload):
    path = os.path.join(GOLDEN_DIR, name + ".json")
    if os.environ.get("MC_LAYERS_RECORD") == "1":
        os.makedirs(GOLDEN_DIR, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1, sort_keys=True)
            f.write("\n")
        return
    assert os.path.isfile(path), (
        "缺少层 golden：{}（用 MC_LAYERS_RECORD=1 生成）".format(name))
    with open(path, encoding="utf-8") as f:
        want = json.load(f)
    if payload != want:
        raise AssertionError("层 golden 漂移：{}\n  {}".format(
            name, "\n  ".join(first_diffs(want, payload))))


def golden_payload(out, tmp):
    """把一次渲染输出折叠为可比对 payload（data + html/datajs 摘要）。

    ``out`` 需含 ``data`` / ``html`` / ``datajs`` 三个键（e_report 套件的
    渲染结果形状）。体积噪声字段置零，与 cells 口径一致。
    """
    data = canonical(out["data"], tmp)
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
