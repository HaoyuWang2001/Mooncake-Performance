"""F 层 · 实例面：创建即冻结配置快照，删除连带快照清理。

E-504（L5）：实例 = 表单快照（selector + flags），创建不运行；快照对
配置树只读（F 不写 configs/）。
"""
import os

import pytest

from layers.f_webui import fixtures

pytestmark = pytest.mark.layer

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

INSTANCE_BODY = {
    "name": "zz-f-layer-instance",
    "selector": {"files": ["configs/python/basic/get.json"]},
    "flags": {"deploy": "ssh",
              "cluster": "configs/_ssh/cluster.json",
              "global": "configs/_ssh/global.json",
              "profile": "configs/_ssh/profile.json"},
}


def test_instance_create_snapshot_delete(monkeypatch, tmp_path):
    api, dirs, guard = fixtures.start_server(monkeypatch, tmp_path)
    iid = None
    with guard:
        try:
            code, d = api.req("POST", "/api/instances", INSTANCE_BODY)
            assert code == 200, d
            inst = d["instance"]
            iid = inst["id"]
            assert inst["status"] == "created"
            assert inst["snapshot"]["files"] >= 4

            snap_dir = os.path.join(ROOT, "webui", "data", "instances", iid)
            assert os.path.isfile(os.path.join(snap_dir, "snapshot.json"))

            code, d = api.req("GET", "/api/instances")
            assert iid in [i["id"] for i in d["instances"]]

            code, snap = api.req("GET", "/api/instances/{}/snapshot".format(iid))
            assert code == 200 and snap["files"]
            groups = {f["group"] for f in snap["files"]}
            assert {"部署配置", "场景配置", "继承碎片", "元数据"} <= groups

            code, d = api.req(
                "GET", "/api/instances/{}/snapshot/file?path={}".format(
                    iid, "configs/_ssh/profile.json"))
            assert code == 200 and d["bytes"] > 0

            code, d = api.req("DELETE", "/api/instances/" + iid)
            assert code == 200 and d["deleted"] == iid
            assert not os.path.isdir(snap_dir)
            code, d = api.req("GET", "/api/instances/" + iid)
            assert code == 404
            iid = None
        finally:
            if iid:
                api.req("DELETE", "/api/instances/" + iid)
