"""格矩阵声明：8 格齐全、三维一致、unsupported 显式（Q8/Q16/Q24）。"""
import cell_support

ENGINES = {"python", "kvtest"}
SCENARIOS = {"basic", "pipeline"}
DEPLOYS = {"k8s", "ssh"}


def test_cell_declaration_is_consistent(cell):
    assert cell["id"] == "{}-{}-{}".format(
        cell["engine"], cell["scenario"], cell["deploy"])
    assert cell["engine"] in ENGINES, cell["id"]
    assert cell["scenario"] in SCENARIOS, cell["id"]
    assert cell["deploy"] in DEPLOYS, cell["id"]
    assert isinstance(cell["supported"], bool), cell["id"]
    if cell["supported"]:
        assert cell["fixture"], cell["id"]
    else:
        assert cell["reason"].strip(), "unsupported 格必须写明原因: " + cell["id"]


def test_cell_set_is_the_complete_2x2x2():
    cells = cell_support.matrix()
    ids = [c["id"] for c in cells]
    assert len(ids) == 8, ids
    assert len(set(ids)) == 8, ids
    got = {(c["engine"], c["scenario"], c["deploy"]) for c in cells}
    want = {(e, s, d) for e in ENGINES for s in SCENARIOS for d in DEPLOYS}
    assert got == want, sorted(want - got)
    unsupported = {c["id"] for c in cells if not c["supported"]}
    # P6 之前 kvtest×basic 没有 runner（Q16）；补齐后本断言需同步收紧。
    assert unsupported == {"kvtest-basic-k8s", "kvtest-basic-ssh"}, unsupported
