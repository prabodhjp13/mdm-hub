"""Stage 5 – stable golden ID (UCIC) allocation with merge/split lineage."""
from __future__ import annotations

from collections import Counter, defaultdict

import pandas as pd

from mdm.core.store import Store, now
from mdm.standardise.transforms import luhn_digit


def format_id(cfg: dict, seq: int) -> str:
    g = cfg["golden_id"]
    body = str(seq).zfill(g["length"])
    chk = luhn_digit(body) if g.get("check_digit", "luhn") == "luhn" else ""
    return f"{g['prefix']}{body}{chk}"


def valid_id(cfg: dict, gid: str) -> bool:
    g = cfg["golden_id"]
    if not gid.startswith(g["prefix"]):
        return False
    rest = gid[len(g["prefix"]):]
    if g.get("check_digit", "luhn") == "none":
        return rest.isdigit() and len(rest) == g["length"]
    return rest.isdigit() and len(rest) == g["length"] + 1 and luhn_digit(rest[:-1]) == rest[-1]


def resolve(store: Store, domain: str, gid: str) -> str:
    """Follow MERGE lineage from any historical ID to the current one."""
    seen = set()
    while gid not in seen:
        seen.add(gid)
        df = store.query("SELECT merged_into FROM golden_status WHERE domain=? AND golden_id=?", (domain, gid))
        if df.empty or not df.iloc[0, 0]:
            return gid
        gid = df.iloc[0, 0]
    return gid


def allocate(store: Store, cfg: dict, clusters: pd.DataFrame, std: pd.DataFrame,
             prior_xref: pd.DataFrame, run_id: str, persist: bool = True) -> tuple[pd.DataFrame, dict]:
    domain = cfg["domain"]
    g = cfg["golden_id"]
    series = g.get("series", g["name"])
    rule = g.get("merge_survivor", "oldest")
    ts = now()

    status = store.query("SELECT golden_id, status, created_ts FROM golden_status WHERE domain=?", (domain,))
    created = dict(zip(status.golden_id, status.created_ts))
    active_prior = set(status[status.status == "ACTIVE"].golden_id)

    present = set(clusters.rid)
    prior = {r: gid for r, gid in zip(prior_xref.rid, prior_xref.golden_id) if r in present}
    cl_of = dict(zip(clusters.rid, clusters.cluster_key))
    prio = dict(zip(std.rid, std.priority))

    count: dict[str, Counter] = defaultdict(Counter)       # prior gid -> {cluster: n members}
    best_prio: dict[tuple[str, str], int] = {}
    for r, gid in prior.items():
        c = cl_of[r]
        count[gid][c] += 1
        best_prio[(gid, c)] = min(best_prio.get((gid, c), 10 ** 9), prio.get(r, 10 ** 9))
    home = {gid: sorted(cnt.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] for gid, cnt in count.items()}
    contenders: dict[str, list[str]] = defaultdict(list)
    for gid, c in home.items():
        contenders[c].append(gid)

    def age_key(gid):
        return (created.get(gid, ""), gid)

    cluster_keys = sorted(clusters.cluster_key.unique())
    chosen: dict[str, str] = {}
    retired: dict[str, str] = {}
    need_new = [c for c in cluster_keys if not contenders.get(c)]
    new_ids = list(store.next_ids(series, len(need_new))) if need_new and persist else \
        list(range(10 ** 12, 10 ** 12 + len(need_new)))
    new_by_cluster = {c: format_id(cfg, s) for c, s in zip(need_new, new_ids)}
    for c in cluster_keys:
        cont = contenders.get(c)
        if not cont:
            chosen[c] = new_by_cluster[c]
            continue
        if len(cont) == 1:
            chosen[c] = cont[0]
            continue
        if rule == "largest_cluster":
            surv = sorted(cont, key=lambda p: (-count[p][c], age_key(p)))[0]
        elif rule == "source_priority":
            surv = sorted(cont, key=lambda p: (best_prio[(p, c)], age_key(p)))[0]
        else:
            surv = sorted(cont, key=age_key)[0]
        chosen[c] = surv
        for p in cont:
            if p != surv:
                retired[p] = surv

    lineage = [(domain, old, new, "MERGE", run_id, ts) for old, new in sorted(retired.items())]
    splits = 0
    for gid, cnt in count.items():
        for c in cnt:
            if c != home[gid] and chosen[c] != gid:
                lineage.append((domain, gid, chosen[c], "SPLIT", run_id, ts))
                splits += 1
    lineage = list(dict.fromkeys(lineage))

    inactive = sorted(g_ for g_ in active_prior if g_ not in count and g_ not in retired)
    xref = pd.DataFrame({"rid": clusters.rid.values,
                         "golden_id": [chosen[c] for c in clusters.cluster_key.values],
                         "cluster_key": clusters.cluster_key.values})
    stats = {"new_ids": len(need_new), "retained": sum(1 for c in cluster_keys if contenders.get(c)),
             "merges": len(retired), "splits": splits, "inactive": len(inactive),
             "clusters": len(cluster_keys)}

    if persist:
        with store.conn() as cn:
            cn.executemany("INSERT INTO golden_id_lineage VALUES(?,?,?,?,?,?)", lineage)
            cn.executemany("INSERT OR IGNORE INTO golden_status VALUES(?,?,?,?,?,?)",
                           [(domain, gid, "ACTIVE", run_id, ts, None) for gid in new_by_cluster.values()])
            cn.executemany("UPDATE golden_status SET status='RETIRED', merged_into=? WHERE domain=? AND golden_id=?",
                           [(new, domain, old) for old, new in retired.items()])
            cn.executemany("UPDATE golden_status SET status='INACTIVE' WHERE domain=? AND golden_id=?",
                           [(domain, gid) for gid in inactive])
    return xref, stats
