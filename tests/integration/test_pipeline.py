import json

import pandas as pd
import pytest

from mdm.core.config import ConfigStore, list_domain_files
from mdm.evaluate import pairwise_metrics
from mdm.identity import resolve, valid_id
from mdm.io import current
from mdm.pipeline import estimate, run_domain, simulate
from mdm.steward import decide_pair, force_link, open_tasks, set_override

D = "customer_individual"


def partition(store, domain):
    x = current(store.read_table(f"xref_{domain}"))
    return {frozenset(g.rid) for _, g in x.groupby("golden_id")}


def gmap(store, domain):
    x = current(store.read_table(f"xref_{domain}"))
    return dict(zip(x.rid, x.golden_id))


@pytest.fixture(scope="module")
def full(synth_store):
    out = run_domain(D, "full", synth_store)
    return synth_store, out


def test_full_run_quality_and_artifacts(full):
    store, out = full
    truth = pd.read_csv(store.truth_dir / f"{D}_truth.csv", dtype=str)
    m = pairwise_metrics(current(store.read_table(f"xref_{D}")), truth)
    assert m["precision"] >= 0.98, m          # never merge different people
    assert m["recall"] >= 0.80, m
    for t in ("std", "block_index", "match_pair", "cluster", "xref", "golden"):
        if t != "cluster":
            assert store.has_table(f"{t}_{D}")
    audit = store.query("SELECT stage, status, config_version FROM mdm_run_audit WHERE run_id=?", (out["run_id"],))
    assert set(audit.status) == {"OK"} and (audit.config_version == 1).all()
    assert {"standardise", "blocking", "scoring", "clustering", "identity", "survivorship"} <= set(audit.stage)


def test_ucic_format_and_golden_lineage_columns(full):
    store, _ = full
    cfg, _ = ConfigStore(store).get_active(D)
    g = current(store.read_table(f"golden_{D}"))
    assert g.golden_id.map(lambda x: valid_id(cfg, x)).all()
    assert g.golden_id.is_unique
    row = g.iloc[0]
    for a in ("full_name", "dob", "mobile", "address"):
        assert f"{a}__src_system" in g.columns and f"{a}__rule" in g.columns
    multi = g[g.member_count > 1].iloc[0]
    assert multi["full_name__src_system"] and multi["full_name__rule"]
    assert isinstance(json.loads(g[g.all_mobiles.notna()].all_mobiles.iloc[0]), list)


def test_std_has_dq_and_no_dummy_values(full):
    store, _ = full
    std = store.read_table(f"std_{D}")
    assert (std.mobile.dropna() != "9999999999").all()
    assert not (std.dob.dropna() == "1900-01-01").any()
    assert std.dq_score.between(0, 1).all()
    assert std.dq_flags.map(len).sum() > 0
    assert "pan_raw" not in std.columns and "aadhaar_token_raw" not in std.columns   # sensitive: no raw copy


def test_pan_conflict_never_shares_a_ucic(full):
    store, _ = full
    std = store.read_table(f"std_{D}").merge(current(store.read_table(f"xref_{D}"))[["rid", "golden_id"]], on="rid")
    per = std.dropna(subset=["pan"]).groupby("golden_id").pan.nunique()
    assert (per == 1).all()


def test_full_rerun_is_idempotent_and_ids_stable(full):
    store, _ = full
    before = gmap(store, D)
    out = run_domain(D, "full", store)
    assert gmap(store, D) == before
    assert out["identity"]["new_ids"] == 0 and out["identity"]["merges"] == 0 and out["identity"]["splits"] == 0
    assert "impact" in out and out["impact"]["records_reassigned"] == 0
    g = store.read_table(f"golden_{D}")
    assert g.is_current.sum() == g.golden_id.nunique()        # no SCD-2 churn when nothing changed
    assert len(g) == g.is_current.sum()


def test_incremental_with_no_changes_is_a_noop(full):
    """Regression: an empty delta used to crash (empty block-index concat, empty golden scope in SCD-2)."""
    store, _ = full
    before = gmap(store, D)
    g_before = store.read_table(f"golden_{D}")
    out = run_domain(D, "incremental", store)
    assert out["blocking"]["added"] == out["blocking"]["changed"] == out["blocking"]["removed"] == 0
    assert out["identity"]["new_ids"] == 0 and out["identity"]["merges"] == 0 and out["identity"]["splits"] == 0
    assert out["survivorship"]["scd2"] == {"inserted": 0, "updated": 0, "closed": 0}
    assert gmap(store, D) == before and len(store.read_table(f"golden_{D}")) == len(g_before)


def test_estimate_and_simulation_do_not_persist(full):
    store, _ = full
    cfg, _ = ConfigStore(store).get_active(D)
    est = estimate(store, cfg)
    assert est["estimated_pairs"] > 0 and "histogram" in est
    before = store.query("SELECT value FROM mdm_sequence").value.tolist()
    sim = simulate(cfg, store, 0.3)
    assert sim["records"] > 0 and sim["cluster_count"] > 0 and 0 <= sim["match_rate"] <= 1
    assert store.query("SELECT value FROM mdm_sequence").value.tolist() == before


def test_steward_match_merges_two_ucics_and_old_id_resolves(full):
    store, _ = full
    before = gmap(store, D)
    tasks = open_tasks(store, D, "PAIR_REVIEW")
    assert len(tasks) > 0
    pick = None
    for t in tasks.itertuples():
        if before[t.id_a] != before[t.id_b]:
            pick = t
            break
    assert pick is not None
    retired_candidate = max(before[pick.id_a], before[pick.id_b])
    decide_pair(store, int(pick.task_id), "MATCH", "steward1", "same person")
    out = run_domain(D, "recluster", store)
    after = gmap(store, D)
    assert after[pick.id_a] == after[pick.id_b]
    assert out["identity"]["merges"] >= 1
    survivor = resolve(store, D, retired_candidate)
    assert survivor == after[pick.id_a]
    lin = store.query("SELECT * FROM golden_id_lineage WHERE action='MERGE'")
    assert len(lin) >= 1
    done = store.query("SELECT status, decision, decided_by FROM steward_task WHERE task_id=?", (int(pick.task_id),))
    assert done.iloc[0].tolist() == ["DECIDED", "MATCH", "steward1"]
    assert store.query("SELECT COUNT(*) n FROM audit_log WHERE action='STEWARD_MATCH'").n[0] == 1


def test_steward_cannot_link_splits_a_pair_cluster(full):
    store, _ = full
    x = current(store.read_table(f"xref_{D}"))
    two = x[x.cluster_size == 2].groupby("golden_id").rid.apply(list)
    a, b = two.iloc[0]
    old = gmap(store, D)[a]
    force_link(store, D, a, b, "CANNOT_LINK", "steward1")
    out = run_domain(D, "recluster", store)
    after = gmap(store, D)
    assert after[a] != after[b] and old in (after[a], after[b])      # one side keeps the UCIC
    assert out["identity"]["splits"] >= 1
    assert store.query("SELECT COUNT(*) n FROM golden_id_lineage WHERE action='SPLIT'").n[0] >= 1


def test_steward_override_pins_attribute(full):
    store, _ = full
    g = current(store.read_table(f"golden_{D}"))
    gid = g[g.member_count > 1].golden_id.iloc[0]
    set_override(store, D, gid, "full_name", "PINNED NAME", "steward1")
    run_domain(D, "recluster", store)
    row = current(store.read_table(f"golden_{D}")).set_index("golden_id").loc[gid]
    assert row.full_name == "PINNED NAME" and row.full_name__rule == "steward_override"


def test_incremental_equals_full_rebuild(synth_store, tmp_path_factory):
    store = synth_store
    run_domain(D, "full", store)
    base = gmap(store, D)
    # --- a delta: an exact duplicate of an existing CBS customer, a brand-new person, an edit ------
    p = store.bronze_dir / "cbs_customer.csv"
    df = pd.read_csv(p, dtype=str, keep_default_na=False)
    dup = df.iloc[[5]].copy()
    dup["CUST_ID"] = "CBNEWDUP1"
    new = df.iloc[[6]].copy()
    new[["CUST_ID", "PAN_NO", "AADHAAR_REF", "CKYC_NO", "MOBILE_NO", "EMAIL", "FIRST_NAME", "MIDDLE_NAME", "LAST_NAME",
         "DOB"]] = ["CBNEWPER1", "QWERT9999Z", "", "", "7000011111", "", "ZUBIN", "", "QUASIMODO", "1971-02-03"]
    df.loc[10, "MOBILE_NO"] = "7000022222"
    pd.concat([df, dup, new], ignore_index=True).to_csv(p, index=False)

    out = run_domain(D, "incremental", store)
    inc = gmap(store, D)
    assert out["blocking"]["added"] == 2 and out["blocking"]["changed"] >= 1
    assert inc["CBS:CBNEWDUP1"] == inc["CBS:" + df.iloc[5]["CUST_ID"]]                         # joined existing UCIC
    assert inc["CBS:CBNEWPER1"] not in set(base.values())                                       # new person, new UCIC
    unchanged = [r for r in base if r in inc]
    assert sum(base[r] == inc[r] for r in unchanged) / len(unchanged) > 0.97                    # UCICs are stable

    # equivalent to a from-scratch rebuild on the same data (same clusters)
    from mdm.core.store import Store
    from mdm.core.config import ConfigStore as CS
    fresh = Store(tmp_path_factory.mktemp("fresh"))
    for f in store.bronze_dir.glob("*.csv"):
        (fresh.bronze_dir / f.name).write_bytes(f.read_bytes())
    CS(fresh).bootstrap_from_files(only=[D])
    run_domain(D, "full", fresh)
    inc_clusters = partition(store, D)
    # steward decisions made in earlier tests only exist in `store`; compare ignoring those pairs
    full_clusters = partition(fresh, D)
    agree = len(inc_clusters & full_clusters) / len(full_clusters)
    assert agree > 0.98, agree
    # golden table still has exactly one current row per UCIC, and history is retained
    g = store.read_table(f"golden_{D}")
    assert g[g.is_current].golden_id.is_unique
    assert len(g) > g.is_current.sum()


@pytest.mark.parametrize("domain", [d for d in list_domain_files() if d != D])
def test_every_other_domain_runs_from_config_alone(synth_store, domain):
    order = ["product", "branch"]          # referenced by account relationships
    for d in order:
        if d != domain:
            run_domain(d, "full", synth_store)
    out = run_domain(domain, "full", synth_store)
    g = current(synth_store.read_table(f"golden_{domain}"))
    assert len(g) > 0 and out["identity"]["clusters"] == len(g)


def test_account_relationships_link_customer_product_branch(synth_store):
    rel = synth_store.read_table("mdm_relationship")
    types = set(rel.rel_type)
    assert {"PRIMARY_HOLDER", "JOINT_HOLDER", "ACCOUNT_PRODUCT", "ACCOUNT_BRANCH"} <= types
    holder = rel[rel.rel_type == "PRIMARY_HOLDER"].iloc[0]
    assert holder.from_domain == "customer_individual" and holder.to_domain == "account"
    ucics = set(current(synth_store.read_table(f"golden_{D}")).golden_id)
    assert set(rel[rel.rel_type.isin(["PRIMARY_HOLDER", "JOINT_HOLDER"])].from_gid) <= ucics


def test_non_individual_shares_ucic_series_without_collisions(synth_store):
    ind = set(current(synth_store.read_table(f"golden_{D}")).golden_id)
    non = set(current(synth_store.read_table("golden_customer_non_individual")).golden_id)
    assert non and not (ind & non) and all(x.startswith("UC") for x in non)


def test_lookup_api(synth_store, monkeypatch):
    from fastapi.testclient import TestClient
    import mdm.api.app as api
    monkeypatch.setattr(api, "_store", synth_store)
    c = TestClient(api.app)
    g = current(synth_store.read_table(f"golden_{D}"))
    gid = g[g.member_count > 1].golden_id.iloc[0]
    r = c.get(f"/v1/{D}/golden/{gid}")
    assert r.status_code == 200 and r.json()["found"] and len(r.json()["members"]) > 1
    pan = r.json()["golden"]["pan"]
    assert pan is None or pan.startswith("******")        # PII masked by default
    retired = synth_store.query("SELECT golden_id, merged_into FROM golden_status WHERE status='RETIRED'")
    if len(retired):
        row = retired.iloc[0]
        rr = c.get(f"/v1/{D}/golden/{row.golden_id}").json()
        assert rr["golden_id"] != row.golden_id
    assert c.get(f"/v1/{D}/golden/UC999999999999X").status_code == 404
    q = g.mobile.dropna().iloc[0]
    assert len(c.get(f"/v1/{D}/search", params={"q": q}).json()) >= 1
    assert c.get("/health").json() == {"status": "ok"}
