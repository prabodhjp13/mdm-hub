import pandas as pd

from mdm.identity import allocate, format_id, resolve, valid_id

CFG = {"domain": "d", "golden_id": {"name": "UCIC", "prefix": "UC", "length": 12, "check_digit": "luhn",
                                    "merge_survivor": "oldest"}}


def _inputs(members: dict[str, list[str]]):
    rows = [(r, k) for k, rs in members.items() for r in rs]
    cl = pd.DataFrame(rows, columns=["rid", "cluster_key"])
    cl["cluster_size"] = cl.groupby("cluster_key")["rid"].transform("size")
    std = pd.DataFrame({"rid": cl.rid, "priority": 1})
    return cl, std


def _run(store, members, prior, run="r"):
    cl, std = _inputs(members)
    px = pd.DataFrame({"rid": list(prior), "golden_id": list(prior.values())})
    xref, stats = allocate(store, CFG, cl, std, px, run)
    return dict(zip(xref.rid, xref.golden_id)), stats


def test_id_format_and_luhn():
    gid = format_id(CFG, 1)
    assert gid.startswith("UC") and len(gid) == 2 + 12 + 1 and valid_id(CFG, gid)
    assert not valid_id(CFG, gid[:-1] + str((int(gid[-1]) + 1) % 10))


def test_new_then_retained_then_new_never_reuses(tmp_store):
    g1, s1 = _run(tmp_store, {"c1": ["a", "b"], "c2": ["c"]}, {})
    assert s1["new_ids"] == 2 and g1["a"] == g1["b"] != g1["c"]
    g2, s2 = _run(tmp_store, {"x1": ["a", "b", "d"], "x2": ["c"]}, g1, "r2")      # d joins; IDs retained
    assert g2["a"] == g1["a"] and g2["c"] == g1["c"] and s2["new_ids"] == 0
    g3, s3 = _run(tmp_store, {"k": ["a", "b", "d"], "z": ["e"]}, g2, "r3")        # c vanished, e is new
    assert s3["inactive"] == 1 and s3["new_ids"] == 1
    assert g3["e"] not in set(g1.values())                                       # never reused


def test_merge_keeps_oldest_and_logs_lineage(tmp_store):
    g1, _ = _run(tmp_store, {"c1": ["a"], "c2": ["b"]}, {})
    old, young = g1["a"], g1["b"]
    assert old < young
    g2, s2 = _run(tmp_store, {"m": ["a", "b"]}, g1, "r2")
    assert g2["a"] == g2["b"] == old and s2["merges"] == 1
    assert resolve(tmp_store, "d", young) == old
    lin = tmp_store.query("SELECT old_id, new_id, action FROM golden_id_lineage WHERE action='MERGE'")
    assert lin.values.tolist() == [[young, old, "MERGE"]]


def test_split_largest_part_keeps_id(tmp_store):
    g1, _ = _run(tmp_store, {"c": ["a", "b", "c"]}, {})
    uc = g1["a"]
    g2, s2 = _run(tmp_store, {"p1": ["a", "b"], "p2": ["c"]}, g1, "r2")
    assert g2["a"] == g2["b"] == uc and g2["c"] != uc and s2["splits"] == 1
    lin = tmp_store.query("SELECT old_id, new_id, action FROM golden_id_lineage WHERE action='SPLIT'")
    assert lin.values.tolist() == [[uc, g2["c"], "SPLIT"]]
    assert resolve(tmp_store, "d", uc) == uc            # a split does not retire the parent


def test_merge_survivor_largest_cluster(tmp_store):
    cfg = {**CFG, "golden_id": {**CFG["golden_id"], "merge_survivor": "largest_cluster"}}
    cl, std = _inputs({"c1": ["a"], "c2": ["b", "c", "d"]})
    x1, _ = allocate(tmp_store, cfg, cl, std, pd.DataFrame(columns=["rid", "golden_id"]), "r1")
    g1 = dict(zip(x1.rid, x1.golden_id))
    cl2, std2 = _inputs({"m": ["a", "b", "c", "d"]})
    x2, _ = allocate(tmp_store, cfg, cl2, std2, x1[["rid", "golden_id"]], "r2")
    assert set(x2.golden_id) == {g1["b"]}              # the bigger prior cluster's ID survives
