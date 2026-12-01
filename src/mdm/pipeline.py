"""Orchestrates stages 1–6 for one domain. Every stage is keyed by run_id and restartable
(tables are overwritten / SCD-2 merged, never appended blindly)."""
from __future__ import annotations

import json
import time
import uuid
from contextlib import contextmanager

import pandas as pd

from mdm.blocking import block_stats, build_block_index, generate_pairs, update_block_index
from mdm.cluster import cluster_records
from mdm.core.config import ConfigStore, validate_config
from mdm.core.store import Store, now
from mdm.identity import allocate
from mdm.incremental import affected_golden_ids, detect_delta
from mdm.io import current, scd2_apply
from mdm.match import PAIR_COLS, Matcher
from mdm.relationship import build_relationships
from mdm.standardise import standardise_domain
from mdm.steward import load_decisions, load_overrides, sync_tasks
from mdm.survivorship import build_golden, golden_attributes

XREF_COLS = ["rid", "src_system", "src_record_id", "golden_id", "cluster_key", "cluster_size"]


class Run:
    def __init__(self, store: Store, domain: str, run_id: str, version: int | None, mode: str):
        self.store, self.domain, self.run_id, self.version, self.mode = store, domain, run_id, version, mode
        self.summary: dict = {"run_id": run_id, "domain": domain, "mode": mode, "config_version": version}

    @contextmanager
    def stage(self, name: str):
        info: dict = {"rows_in": None, "rows_out": None, "detail": {}}
        t0, started = time.time(), now()
        status = "OK"
        try:
            yield info
        except Exception as e:  # noqa: BLE001
            status, info["detail"] = "FAILED", {"error": repr(e)}
            raise
        finally:
            sec = round(time.time() - t0, 3)
            self.store.execute(
                "INSERT INTO mdm_run_audit VALUES(?,?,?,?,?,?,?,?,?,?)",
                (self.run_id, self.domain, name, status, info["rows_in"], info["rows_out"], sec, self.version,
                 started, json.dumps(info["detail"], default=str)))
            self.summary[name] = {"seconds": sec, "rows_in": info["rows_in"], "rows_out": info["rows_out"],
                                  **info["detail"]}


def _ts_run() -> str:
    return time.strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:6]


def prepare_cfg(store: Store, domain: str, cfg: dict | None, config_version: int | None):
    cs = ConfigStore(store)
    if cfg is not None:
        errs = validate_config(cfg)
        if errs:
            raise ValueError("invalid config: " + "; ".join(errs))
        return cfg, config_version
    if config_version is not None:
        return cs.get(domain, config_version), config_version
    return cs.get_active(domain)


def estimate(store: Store, cfg: dict, sample: float | None = None) -> dict:
    """Pair-count estimate shown in the UI before a run."""
    std = standardise_domain(cfg, store, sample)
    return {"records": len(std), **block_stats(build_block_index(std, cfg), cfg["blocking"].get("max_block_size", 1000))}


def score_candidates(cfg: dict, std: pd.DataFrame, pairs: pd.DataFrame, run_id: str,
                     store: Store | None = None) -> pd.DataFrame:
    must, cannot = load_decisions(store, cfg["domain"]) if store else (set(), set())
    return Matcher(cfg, cannot, must).score_pairs(std, pairs, run_id)


def run_domain(domain: str, mode: str = "full", store: Store | None = None, config_version: int | None = None,
               cfg: dict | None = None, user: str = "system", sample: float | None = None) -> dict:
    """mode: full | incremental | recluster (re-apply steward decisions on stored pairs)."""
    store = store or Store()
    cfg, version = prepare_cfg(store, domain, cfg, config_version)
    run = Run(store, domain, _ts_run(), version, mode)
    rid_, ts = run.run_id, now()
    maxb = cfg["blocking"].get("max_block_size", 1000)
    must, cannot = load_decisions(store, domain)
    prior_xref_all = store.read_or_empty(f"xref_{domain}", XREF_COLS + ["valid_from", "valid_to", "is_current", "row_hash"])
    prior_xref = current(prior_xref_all)
    delta = None

    if mode == "recluster":
        with run.stage("load") as s:
            std = store.read_table(f"std_{domain}")
            pairs = store.read_table(f"match_pair_{domain}")
            s["rows_out"] = len(std)
    else:
        with run.stage("standardise") as s:
            std = standardise_domain(cfg, store, sample)
            s["rows_out"] = len(std)
            s["detail"] = {"avg_dq_score": round(float(std.dq_score.mean()), 4) if len(std) else None}
        if mode == "incremental":
            if not store.has_table(f"std_{domain}"):
                raise RuntimeError("no previous full run: run mode=full first")
            prior_std = store.read_table(f"std_{domain}")
            delta = detect_delta(prior_std, std)
            changed_or_new = delta["added"] | delta["changed"]
            with run.stage("blocking") as s:
                old_idx = store.read_table(f"block_index_{domain}")
                new_part = build_block_index(std[std.rid.isin(changed_or_new)], cfg)
                index = update_block_index(old_idx, new_part, delta["removed"] | changed_or_new)
                cand = generate_pairs(index, maxb, delta_rids=changed_or_new)
                s["rows_in"], s["rows_out"] = len(changed_or_new), len(cand)
                s["detail"] = {k: len(v) for k, v in delta.items()}
            with run.stage("scoring") as s:
                new_pairs = score_candidates(cfg, std, cand, rid_, store)
                old_pairs = store.read_or_empty(f"match_pair_{domain}", PAIR_COLS)
                touched = delta["removed"] | changed_or_new
                keep = old_pairs[~(old_pairs.id_a.isin(touched) | old_pairs.id_b.isin(touched))]
                pairs = pd.concat([keep, new_pairs], ignore_index=True)
                s["rows_in"], s["rows_out"] = len(cand), len(new_pairs)
        else:
            with run.stage("blocking") as s:
                index = build_block_index(std, cfg)
                stats = block_stats(index, maxb)
                cand = generate_pairs(index, maxb)
                s["rows_in"], s["rows_out"] = len(std), len(cand)
                s["detail"] = {k: stats[k] for k in ("blocks", "oversized_blocks", "estimated_pairs")}
            with run.stage("scoring") as s:
                pairs = score_candidates(cfg, std, cand, rid_, store)
                s["rows_in"], s["rows_out"] = len(cand), len(pairs)
                s["detail"] = {"decisions": pairs.decision.value_counts().to_dict() if len(pairs) else {}}
        store.write_table(f"std_{domain}", std)
        store.write_table(f"block_index_{domain}", index)
        store.write_table(f"match_pair_{domain}", pairs)

    with run.stage("clustering") as s:
        clusters, cstats = cluster_records(std, pairs, cfg, must, cannot)
        s["rows_in"], s["rows_out"] = len(pairs), cstats["clusters"]
        s["detail"] = {k: v for k, v in cstats.items() if k != "refused"}

    with run.stage("identity") as s:
        xref_new, istats = allocate(store, cfg, clusters, std, prior_xref, rid_)
        xref_new = xref_new.merge(std[["rid", "src_system", "src_record_id"]], on="rid").merge(
            clusters[["rid", "cluster_size"]], on="rid")[XREF_COLS]
        xref_all, xs = scd2_apply(prior_xref_all if len(prior_xref_all) else None, xref_new, "rid",
                                  ["golden_id", "cluster_key", "cluster_size"], ts)
        store.write_table(f"xref_{domain}", xref_all)
        s["rows_in"], s["rows_out"] = len(clusters), istats["clusters"]
        s["detail"] = {**istats, "xref": xs}

    with run.stage("survivorship") as s:
        overrides = load_overrides(store, domain)
        prior_golden = store.read_or_empty(f"golden_{domain}", ["golden_id", "is_current"])
        scope = None
        if mode == "incremental" and len(prior_golden):
            scope = affected_golden_ids(prior_xref, xref_new, delta)
            # steward overrides apply to the ID they pin; rebuild those too
            scope |= {g for g, _ in overrides}
        elif mode == "recluster" and len(prior_golden):
            scope = None
        golden = build_golden(cfg, std, xref_new, overrides, scope)
        scope_keys = scope if scope is not None else None
        # prior IDs that are retired / inactive must be closed even in incremental scope
        if scope is not None and len(prior_golden):
            live = set(xref_new.golden_id)
            dead = set(current(prior_golden).golden_id) - live
            scope_keys = scope | dead
        tracked = [c for c in golden.columns if c not in ("golden_id",)] if len(golden) else []
        gold_all, gs = scd2_apply(prior_golden if len(prior_golden) else None, golden, "golden_id", tracked, ts,
                                  scope_keys)
        store.write_table(f"golden_{domain}", gold_all)
        s["rows_in"], s["rows_out"] = len(std), len(golden)
        s["detail"] = {"scd2": gs, "rebuilt_all": scope is None}

    with run.stage("stewardship") as s:
        steward = sync_tasks(store, cfg, pairs, clusters, rid_)
        s["detail"] = steward

    if cfg.get("relationships"):
        with run.stage("relationships") as s:
            s["rows_out"] = build_relationships(store, cfg, rid_)

    if mode == "full" and len(prior_xref):
        run.summary["impact"] = impact_report(store, cfg, prior_xref, xref_new, prior_golden, golden, istats, rid_)
    run.summary["identity"] = istats
    run.summary["records"] = len(std)
    store.audit(user, f"RUN_{mode.upper()}", domain, rid_)
    return run.summary


def impact_report(store: Store, cfg: dict, prior_xref, new_xref, prior_golden, new_golden, istats, run_id) -> dict:
    """Before/after comparison for a full rebuild: merges, splits, re-assigned records, changed attributes."""
    p = dict(zip(prior_xref.rid, prior_xref.golden_id))
    moved = sum(1 for r, g in zip(new_xref.rid, new_xref.golden_id) if r in p and p[r] != g)
    changed: dict[str, int] = {}
    if len(prior_golden) and len(new_golden):
        old = current(prior_golden).set_index("golden_id")
        new = new_golden.set_index("golden_id")
        common = old.index.intersection(new.index)
        for name, _, _ in golden_attributes(cfg):
            if name in old.columns and name in new.columns and len(common):
                a, b = old.loc[common, name].astype(str), new.loc[common, name].astype(str)
                n = int((a != b).sum())
                if n:
                    changed[name] = n
    rep = {"run_id": run_id, "clusters_before": int(prior_xref.golden_id.nunique()),
           "clusters_after": int(new_xref.golden_id.nunique()), "merges": istats["merges"],
           "splits": istats["splits"], "records_reassigned": moved, "attribute_changes": changed}
    (store.warehouse_dir / f"impact_{cfg['domain']}_{run_id}.json").write_text(json.dumps(rep, indent=2))
    return rep


def simulate(cfg: dict, store: Store, sample: float = 0.05, seed: int = 7) -> dict:
    """Rule simulator: runs stages 1–4 in memory on a sample. Nothing is persisted, no IDs issued."""
    errs = validate_config(cfg)
    if errs:
        raise ValueError("; ".join(errs))
    std = standardise_domain(cfg, store, sample, seed)
    index = build_block_index(std, cfg)
    cand = generate_pairs(index, cfg["blocking"].get("max_block_size", 1000))
    must, cannot = load_decisions(store, cfg["domain"])
    pairs = Matcher(cfg, cannot, must).score_pairs(std, cand, "sim")
    clusters, cstats = cluster_records(std, pairs, cfg, must, cannot)
    sizes = clusters.drop_duplicates("cluster_key").cluster_size
    return {"std": std, "pairs": pairs, "clusters": clusters, "cluster_stats": cstats,
            "records": len(std), "candidate_pairs": len(cand),
            "decisions": pairs.decision.value_counts().to_dict() if len(pairs) else {},
            "match_rate": float((clusters.cluster_size > 1).mean()) if len(clusters) else 0.0,
            "cluster_count": int(clusters.cluster_key.nunique()),
            "size_distribution": sizes.value_counts().sort_index().to_dict()}
