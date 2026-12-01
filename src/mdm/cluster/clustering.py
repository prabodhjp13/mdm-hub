"""Stage 4 – clustering: connected components with over-merge guards.

Edges are processed best-first (Kruskal order) with union-find. A union is refused when it would
put two different valid strong IDs (e.g. two PANs) in one cluster, or join a steward cannot-link
pair – which is exactly "split at the weakest edge". Steward must-link edges go first.
"""
from __future__ import annotations

import pandas as pd


def cluster_records(std: pd.DataFrame, pairs: pd.DataFrame, cfg: dict,
                    must_link: set[tuple[str, str]] | None = None,
                    cannot_link: set[tuple[str, str]] | None = None) -> tuple[pd.DataFrame, dict]:
    cl = cfg["clustering"]
    min_edge = cl.get("min_edge_score", 0.0)
    strong = cl.get("strong_id_attrs", [])
    rids = std["rid"].tolist()
    parent = {r: r for r in rids}
    members = {r: [r] for r in rids}
    ids: dict[str, dict[str, set]] = {r: {} for r in rids}
    if strong:
        sub = std[["rid"] + strong]
        for rec in sub.astype(object).where(sub.notna(), None).to_dict("records"):
            ids[rec["rid"]] = {a: ({rec[a]} if rec[a] is not None else set()) for a in strong}
    cannot = set(cannot_link or ())
    cl_adj: dict[str, set[str]] = {}
    for a, b in cannot:
        cl_adj.setdefault(a, set()).add(b)
        cl_adj.setdefault(b, set()).add(a)

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    stats = {"edges_used": 0, "edges_pruned": 0, "edges_refused_conflict": 0, "refused": []}

    def union(a, b, score, forced=False):
        ra, rb = find(a), find(b)
        if ra == rb:
            return
        if not forced:
            for attr in strong:
                if len(ids[ra][attr] | ids[rb][attr]) > 1:
                    stats["edges_refused_conflict"] += 1
                    stats["refused"].append({"id_a": a, "id_b": b, "score": score, "reason": f"conflicting {attr}"})
                    return
            small, large = (ra, rb) if len(members[ra]) < len(members[rb]) else (rb, ra)
            if any(cl_adj.get(m, set()) & set(members[large]) for m in members[small]):
                stats["edges_refused_conflict"] += 1
                stats["refused"].append({"id_a": a, "id_b": b, "score": score, "reason": "cannot-link"})
                return
        if len(members[ra]) < len(members[rb]):
            ra, rb = rb, ra
        parent[rb] = ra
        members[ra].extend(members.pop(rb))
        for attr in strong:
            ids[ra][attr] |= ids[rb][attr]
        stats["edges_used"] += 1

    for a, b in sorted(must_link or ()):
        if a in parent and b in parent:
            union(a, b, 1.0, forced=True)
    edges = pairs[pairs["decision"].isin(["AUTO_MATCH", "MUST_LINK"])] if len(pairs) else pairs
    stats["edges_pruned"] = int((edges["score"] < min_edge).sum()) if len(edges) else 0
    edges = edges[edges["score"] >= min_edge].sort_values(["score", "id_a", "id_b"], ascending=[False, True, True])
    for a, b, s in zip(edges.id_a, edges.id_b, edges.score):
        if a in parent and b in parent:
            union(a, b, float(s))

    root = {r: find(r) for r in rids}
    key = {}
    for r, ro in root.items():
        key[ro] = min(key.get(ro, r), r)  # deterministic cluster key = smallest member rid
    out = pd.DataFrame({"rid": rids, "cluster_key": [key[root[r]] for r in rids]})
    sizes = out.groupby("cluster_key")["rid"].transform("size")
    out["cluster_size"] = sizes.values
    mx = cl.get("max_cluster_size", 50)
    out["oversized"] = out["cluster_size"] > mx
    stats["clusters"] = int(out.cluster_key.nunique())
    stats["oversized_clusters"] = int(out[out.oversized].cluster_key.nunique())
    stats["refused"] = stats["refused"][:50]
    return out, stats
