import pandas as pd

from mdm.blocking import block_stats, build_block_index, generate_pairs
from mdm.cluster import cluster_records

CFG = {"blocking": {"max_block_size": 3, "keys": [["pan"], ["mobile"], ["dob", "name_phon_first3"]]},
       "clustering": {"max_cluster_size": 4, "min_edge_score": 0.8, "strong_id_attrs": ["pan"]}}


def _std(rows):
    df = pd.DataFrame(rows)
    for c in ("pan", "mobile", "dob", "name_phon"):
        if c not in df:
            df[c] = None
    return df.sort_values("rid").reset_index(drop=True)


def test_pairs_are_ordered_deduped_across_keys():
    std = _std([{"rid": "A", "pan": "P", "mobile": "M"}, {"rid": "B", "pan": "P", "mobile": "M"},
                {"rid": "C", "pan": "Q", "mobile": None}])
    pairs = generate_pairs(build_block_index(std, CFG), 3)
    assert pairs.values.tolist() == [["A", "B"]]       # shared via two keys, emitted once, id_a < id_b


def test_null_keys_never_block_and_oversized_blocks_skipped():
    rows = [{"rid": f"R{i}", "mobile": "9999"} for i in range(5)] + [{"rid": "X"}, {"rid": "Y"}]
    std = _std(rows)
    idx = build_block_index(std, CFG)
    assert generate_pairs(idx, 3).empty                  # 5 > max_block_size 3 -> skipped
    st = block_stats(idx, 3)
    assert st["oversized_blocks"] == 1 and st["estimated_pairs"] == 0


def test_incremental_pairs_only_involve_delta():
    std = _std([{"rid": "A", "pan": "P"}, {"rid": "B", "pan": "P"}, {"rid": "C", "pan": "P"}])
    pairs = generate_pairs(build_block_index(std, CFG), 3, delta_rids={"C"})
    assert sorted(map(tuple, pairs.values.tolist())) == [("A", "C"), ("B", "C")]


def _pairs(*edges):
    return pd.DataFrame([{"id_a": a, "id_b": b, "score": s, "decision": "AUTO_MATCH"} for a, b, s in edges])


def test_transitive_closure():
    std = _std([{"rid": r} for r in "ABCD"])
    out, st = cluster_records(std, _pairs(("A", "B", .95), ("B", "C", .9)), CFG)
    cl = dict(zip(out.rid, out.cluster_key))
    assert cl["A"] == cl["B"] == cl["C"] != cl["D"]


def test_min_edge_score_prunes():
    std = _std([{"rid": r} for r in "AB"])
    out, st = cluster_records(std, _pairs(("A", "B", .79)), CFG)
    assert out.cluster_key.nunique() == 2 and st["edges_pruned"] == 1


def test_two_valid_pans_are_split_at_weakest_edge():
    std = _std([{"rid": "A", "pan": "P1"}, {"rid": "B"}, {"rid": "C", "pan": "P2"}])
    # A-B strong, B-C weak: C would drag a second PAN into A's cluster
    out, st = cluster_records(std, _pairs(("A", "B", .99), ("B", "C", .85)), CFG)
    cl = dict(zip(out.rid, out.cluster_key))
    assert cl["A"] == cl["B"] != cl["C"] and st["edges_refused_conflict"] == 1


def test_steward_links():
    std = _std([{"rid": r} for r in "ABCD"])
    out, _ = cluster_records(std, _pairs(("A", "B", .95)), CFG, must_link={("C", "D")}, cannot_link={("A", "B")})
    cl = dict(zip(out.rid, out.cluster_key))
    assert cl["C"] == cl["D"] and cl["A"] != cl["B"]


def test_oversized_cluster_flagged():
    std = _std([{"rid": f"R{i}"} for i in range(6)])
    edges = [(f"R{i}", f"R{i + 1}", .9) for i in range(5)]
    out, st = cluster_records(std, _pairs(*edges), CFG)
    assert out.oversized.all() and st["oversized_clusters"] == 1
