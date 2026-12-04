#!/usr/bin/env python3
"""一次性迁移（P0.5 引入，P5 删除）：pipeline 配置的 dual `client` 块 -> split。

dual（单进程双角色）已移除（Q29），split 是唯一拓扑。规则显式、不猜：

- ``client.count_per_node`` -> ``writer.count_per_node`` + ``reader.count_per_node``
- ``writer.port_base`` 缺省 9101；``reader.port_base`` = ``client.port_base``
  + ``--offset``（默认 100）——split 要求 writer/reader 端口基址不同
- 冲突（两基址相同）直接报错，不静默调整
- kvtest 配置的 ``client`` 块是 split-pod（语义不同），迁移器不动它

默认 dry-run（只打印）；``--write`` 才落盘。lab 本地 ``pipeline_dual_*.json``
由用户跑一次；仓库内配置已在 P0.5 手工转换。
"""
import argparse
import json
import sys


def migrate(cfg, offset=100):
    client = cfg.get("client")
    if not isinstance(client, dict):
        return None
    if cfg.get("scenario") not in (None, "pipeline"):
        return None                      # kvtest split-pod：保持不动
    cpn = int(client.get("count_per_node", 1))
    base = int(client.get("port_base", 9301))
    writer = dict(cfg.get("writer") or {})
    reader = dict(cfg.get("reader") or {})
    writer.setdefault("count_per_node", cpn)
    reader.setdefault("count_per_node", cpn)
    writer.setdefault("port_base", base)
    reader.setdefault("port_base", base + int(offset))
    if int(writer["port_base"]) == int(reader["port_base"]):
        raise SystemExit(
            "writer.port_base == reader.port_base ({}); split 需要不同端口基址"
            .format(writer["port_base"]))
    out = dict(cfg)
    out.pop("client", None)
    out["writer"] = writer
    out["reader"] = reader
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("files", nargs="+")
    ap.add_argument("--offset", type=int, default=100)
    ap.add_argument("--write", action="store_true")
    args = ap.parse_args(argv)
    for path in args.files:
        with open(path, encoding="utf-8") as f:
            cfg = json.load(f)
        new = migrate(cfg, args.offset)
        if new is None:
            print("[skip] {}（无 dual client 块或非 pipeline）".format(path))
            continue
        text = json.dumps(new, ensure_ascii=False, indent=2) + "\n"
        if args.write:
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            print("[write] " + path)
        else:
            print("=== " + path)
            print(text, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
