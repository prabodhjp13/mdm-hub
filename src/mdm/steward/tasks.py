"""Data stewardship: review queue, persistent must-link / cannot-link decisions, attribute overrides."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pandas as pd

from mdm.core.store import Store, now


def _norm(a: str, b: str) -> tuple[str, str]:
    return (a, b) if a < b else (b, a)


def load_decisions(store: Store, domain: str) -> tuple[set, set]:
    d = store.query("SELECT id_a, id_b, decision FROM steward_decision WHERE domain=?", (domain,))
    must = {(r.id_a, r.id_b) for r in d.itertuples() if r.decision == "MUST_LINK"}
    cannot = {(r.id_a, r.id_b) for r in d.itertuples() if r.decision == "CANNOT_LINK"}
    return must, cannot


def load_overrides(store: Store, domain: str) -> dict[tuple[str, str], str]:
    d = store.query("SELECT golden_id, attr, value FROM steward_override WHERE domain=?", (domain,))
    return {(r.golden_id, r.attr): r.value for r in d.itertuples()}


def sync_tasks(store: Store, cfg: dict, pairs: pd.DataFrame, clusters: pd.DataFrame, run_id: str) -> dict:
    """Create tasks for grey-zone pairs and oversized clusters; obsolete tasks that no longer apply."""
    domain = cfg["domain"]
    sla = cfg.get("steward", {}).get("sla_hours", 48)
    created = now()
    due = (datetime.now(timezone.utc) + timedelta(hours=sla)).strftime("%Y-%m-%dT%H:%M:%S")
    existing = store.query("SELECT task_id, task_type, id_a, id_b, cluster_key, status FROM steward_task "
                           "WHERE domain=?", (domain,))
    open_pairs = {(r.id_a, r.id_b): r.task_id for r in existing.itertuples()
                  if r.task_type == "PAIR_REVIEW" and r.status == "OPEN"}
    seen_pairs = {(r.id_a, r.id_b) for r in existing.itertuples() if r.task_type == "PAIR_REVIEW"}
    open_cl = {r.cluster_key: r.task_id for r in existing.itertuples()
               if r.task_type == "OVERSIZED_CLUSTER" and r.status == "OPEN"}
    review = pairs[pairs.decision == "REVIEW"] if len(pairs) else pairs
    review_keys = set(zip(review.id_a, review.id_b))
    new_rows = []
    for r in review.itertuples():
        if (r.id_a, r.id_b) not in seen_pairs:
            new_rows.append((domain, "PAIR_REVIEW", r.id_a, r.id_b, None, float(r.score), "OPEN", None, None, None,
                             created, due, None, None, run_id, json.dumps({"rule": r.rule_id, "sims": r.sims})))
    big = clusters[clusters.oversized].groupby("cluster_key")["rid"].apply(list) if len(clusters) else {}
    for ck, members in dict(big).items():
        if ck not in open_cl:
            new_rows.append((domain, "OVERSIZED_CLUSTER", None, None, ck, None, "OPEN", None, None, None, created,
                             due, None, None, run_id, json.dumps({"size": len(members), "members": members[:200]})))
    obsolete = [tid for k, tid in open_pairs.items() if k not in review_keys]
    obsolete += [tid for ck, tid in open_cl.items() if ck not in set(dict(big))]
    with store.conn() as c:
        c.executemany("INSERT INTO steward_task(domain,task_type,id_a,id_b,cluster_key,score,status,assignee,decision,"
                      "comments,created_ts,due_ts,decided_by,decided_ts,run_id,payload) "
                      "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", new_rows)
        c.executemany("UPDATE steward_task SET status='OBSOLETE' WHERE task_id=?", [(t,) for t in obsolete])
    return {"created": len(new_rows), "obsolete": len(obsolete)}


def open_tasks(store: Store, domain: str | None = None, task_type: str | None = None) -> pd.DataFrame:
    sql, params = "SELECT * FROM steward_task WHERE status='OPEN'", []
    if domain:
        sql += " AND domain=?"
        params.append(domain)
    if task_type:
        sql += " AND task_type=?"
        params.append(task_type)
    return store.query(sql + " ORDER BY due_ts, score DESC", tuple(params))


def decide_pair(store: Store, task_id: int, decision: str, user: str, comment: str = "") -> None:
    """decision: MATCH | NOT_MATCH | DEFER. MATCH/NOT_MATCH persist as must-link / cannot-link."""
    t = store.query("SELECT * FROM steward_task WHERE task_id=?", (task_id,)).iloc[0]
    if decision == "DEFER":
        store.execute("UPDATE steward_task SET comments=? WHERE task_id=?", (comment, task_id))
        return
    link = {"MATCH": "MUST_LINK", "NOT_MATCH": "CANNOT_LINK"}[decision]
    a, b = _norm(t.id_a, t.id_b)
    with store.conn() as c:
        c.execute("INSERT OR REPLACE INTO steward_decision VALUES(?,?,?,?,?,?)", (t.domain, a, b, link, user, now()))
        c.execute("UPDATE steward_task SET status='DECIDED', decision=?, comments=?, decided_by=?, decided_ts=? "
                  "WHERE task_id=?", (decision, comment, user, now(), task_id))
    store.audit(user, f"STEWARD_{decision}", t.domain, f"{a}|{b}")


def force_link(store: Store, domain: str, rid_a: str, rid_b: str, link: str, user: str) -> None:
    """Manual merge (MUST_LINK) or split (CANNOT_LINK) of two source records."""
    a, b = _norm(rid_a, rid_b)
    store.execute("INSERT OR REPLACE INTO steward_decision VALUES(?,?,?,?,?,?)", (domain, a, b, link, user, now()))
    store.audit(user, f"STEWARD_{link}", domain, f"{a}|{b}")


def set_override(store: Store, domain: str, golden_id: str, attr: str, value: str, user: str) -> None:
    store.execute("INSERT OR REPLACE INTO steward_override VALUES(?,?,?,?,?,?)",
                  (domain, golden_id, attr, value, user, now()))
    store.audit(user, "STEWARD_OVERRIDE", domain, f"{golden_id}.{attr}")
