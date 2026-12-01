"""Pandas engine == Spark engine on identical bronze data (local[*] Spark).

Skipped automatically when a Spark session cannot start (e.g. sandboxed environments). Run with:
    pytest tests/spark -q
"""
import shutil

import pandas as pd
import pytest

from mdm.core.config import ConfigStore, list_domain_files
from mdm.core.store import Store
from mdm.evaluate import pairwise_metrics
from mdm.io import current
from mdm.pipeline import run_domain

D = "customer_individual"


@pytest.fixture(scope="module")
def spark():
    try:
        from mdm.spark.session import get_spark
        s = get_spark()
        s.range(1).count()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"Spark cannot start here: {type(e).__name__}")
    return s


@pytest.fixture(scope="module")
def stores(spark, tmp_path_factory):
    import synth_data
    a = Store(tmp_path_factory.mktemp("pd"))
    synth_data.write_customer(a.bronze_dir, 300, 0.10, 5, a.truth_dir)
    synth_data.write_reference_domains(a.bronze_dir, a.truth_dir, 5, 300)
    ConfigStore(a).bootstrap_from_files()
    b = Store(tmp_path_factory.mktemp("sp"))
    for f in a.bronze_dir.glob("*"):
        shutil.copy(f, b.bronze_dir / f.name)
    shutil.copy(a.truth_dir / f"{D}_truth.csv", b.truth_dir)
    ConfigStore(b).bootstrap_from_files()
    return a, b


def partition(store, domain):
    x = current(store.read_table(f"xref_{domain}"))
    return {frozenset(g.rid) for _, g in x.groupby("golden_id")}


def test_full_run_parity_customer(stores):
    from mdm.spark.pipeline import run_domain_spark
    a, b = stores
    run_domain(D, "full", a)
    out = run_domain_spark(D, "full", b)
    assert out["engine"] == "spark"

    # --- stage 1: identical standardised values --------------------------------------------------------------
    sa, sb = (s.read_table(f"std_{D}").sort_values("rid").reset_index(drop=True) for s in (a, b))
    assert list(sa.rid) == list(sb.rid)
    cols = [c for c in sa.columns if c not in ("dq_flags", "row_hash", "last_updated_ts")]
    for c in cols:
        x, y = sa[c].astype(object).where(sa[c].notna(), None), sb[c].astype(object).where(sb[c].notna(), None)
        bad = [(r, p, q) for r, p, q in zip(sa.rid, x, y) if p != q and not (isinstance(p, float) and abs(p - q) < 1e-9)]
        assert not bad, (c, bad[:3])
    assert [sorted(f) for f in sa.dq_flags] == [sorted(f) for f in sb.dq_flags]
    assert (sa.last_updated_ts.fillna(pd.Timestamp(0)).values == sb.last_updated_ts.fillna(pd.Timestamp(0)).values).all()

    # --- stage 3: same scored pairs ----------------------------------------------------------------------------
    pa = a.read_table(f"match_pair_{D}").set_index(["id_a", "id_b"]).sort_index()
    pb = b.read_table(f"match_pair_{D}").set_index(["id_a", "id_b"]).sort_index()
    assert set(pa.index) == set(pb.index)
    assert (pa.decision == pb.loc[pa.index].decision).all()
    assert (pa.rule_id == pb.loc[pa.index].rule_id).all()
    assert (pa.score - pb.loc[pa.index].score).abs().max() < 1e-6

    # --- stage 4/5/6: same clusters, same golden attributes ----------------------------------------------------
    assert partition(a, D) == partition(b, D)
    ga, gb = current(a.read_table(f"golden_{D}")), current(b.read_table(f"golden_{D}"))
    xa, xb = (current(s.read_table(f"xref_{D}")) for s in (a, b))
    key = lambda x: x.groupby("golden_id").rid.apply(lambda r: min(r))   # noqa: E731
    ga = ga.assign(k=ga.golden_id.map(key(xa))).set_index("k").sort_index()
    gb = gb.assign(k=gb.golden_id.map(key(xb))).set_index("k").sort_index()
    assert list(ga.index) == list(gb.index)
    for c in [c for c in ga.columns if c not in ("golden_id", "row_hash", "valid_from", "valid_to", "is_current")]:
        va, vb = ga[c].astype(object).where(ga[c].notna(), None), gb[c].astype(object).where(gb[c].notna(), None)
        bad = [(k, p, q) for k, p, q in zip(ga.index, va, vb) if p != q]
        assert not bad, (c, bad[:3])

    truth = pd.read_csv(b.truth_dir / f"{D}_truth.csv", dtype=str)
    m = pairwise_metrics(xb, truth)
    assert m["precision"] >= 0.98 and m["recall"] >= 0.80, m
    audit = b.query("SELECT stage, status FROM mdm_run_audit WHERE run_id=?", (out["run_id"],))
    assert set(audit.status) == {"OK"}


def test_spark_rerun_keeps_ucics_and_pandas_can_read_spark_tables(stores):
    from mdm.spark.pipeline import run_domain_spark
    _, b = stores
    before = dict(zip(*[current(b.read_table(f"xref_{D}"))[c] for c in ("rid", "golden_id")]))
    out = run_domain_spark(D, "full", b)
    after = dict(zip(*[current(b.read_table(f"xref_{D}"))[c] for c in ("rid", "golden_id")]))
    assert before == after and out["identity"]["new_ids"] == 0
    # mixed engines: a pandas recluster over Spark-written std/pairs works and changes nothing
    out = run_domain(D, "recluster", b)
    assert out["identity"]["new_ids"] == 0 and out["identity"]["merges"] == 0


def test_steward_decisions_apply_in_spark_recluster(stores):
    from mdm.spark.pipeline import run_domain_spark
    from mdm.steward import decide_pair, force_link, open_tasks
    _, b = stores
    t = open_tasks(b, D, "PAIR_REVIEW")
    assert len(t)
    x = current(b.read_table(f"xref_{D}"))
    g = dict(zip(x.rid, x.golden_id))
    pick = next(r for r in t.itertuples() if g[r.id_a] != g[r.id_b])
    decide_pair(b, int(pick.task_id), "MATCH", "s1")
    out = run_domain_spark(D, "recluster", b)
    x2 = current(b.read_table(f"xref_{D}"))
    g2 = dict(zip(x2.rid, x2.golden_id))
    assert g2[pick.id_a] == g2[pick.id_b] and out["identity"]["merges"] >= 1
    two = x2[x2.cluster_size == 2].groupby("golden_id").rid.apply(list).iloc[0]
    force_link(b, D, two[0], two[1], "CANNOT_LINK", "s1")
    out = run_domain_spark(D, "recluster", b)
    x3 = current(b.read_table(f"xref_{D}"))
    g3 = dict(zip(x3.rid, x3.golden_id))
    assert g3[two[0]] != g3[two[1]] and out["identity"]["splits"] >= 1
    assert out["clustering"]["guarded_components"] >= 1       # cannot-link handled by the guarded pass


def test_incremental_spark_matches_incremental_pandas(stores):
    from mdm.spark.pipeline import run_domain_spark
    a, b = stores
    for s in (a, b):                                           # clean slate: drop steward changes from earlier tests
        s.execute("DELETE FROM steward_decision")
        s.execute("DELETE FROM steward_override")
    run_domain(D, "full", a)
    run_domain_spark(D, "full", b)
    for s in (a, b):
        p = s.bronze_dir / "cbs_customer.csv"
        df = pd.read_csv(p, dtype=str, keep_default_na=False)
        dup, new = df.iloc[[5]].copy(), df.iloc[[6]].copy()
        dup["CUST_ID"] = "CBNEWDUP1"
        new[["CUST_ID", "PAN_NO", "AADHAAR_REF", "CKYC_NO", "MOBILE_NO", "EMAIL", "FIRST_NAME", "MIDDLE_NAME",
             "LAST_NAME", "DOB"]] = ["CBNEWPER1", "QWERT9999Z", "", "", "7000011111", "", "ZUBIN", "", "QUASIMODO", "1971-02-03"]
        df.loc[10, "MOBILE_NO"] = "7000022222"
        pd.concat([df, dup, new], ignore_index=True).to_csv(p, index=False)
    base = dict(zip(*[current(b.read_table(f"xref_{D}"))[c] for c in ("rid", "golden_id")]))
    ia = run_domain(D, "incremental", a)
    ib = run_domain_spark(D, "incremental", b)
    assert ib["blocking"]["added"] == ia["blocking"]["added"] == 2
    assert ib["blocking"]["changed"] == ia["blocking"]["changed"]
    assert partition(a, D) == partition(b, D)
    inc = dict(zip(*[current(b.read_table(f"xref_{D}"))[c] for c in ("rid", "golden_id")]))
    assert inc["CBS:CBNEWDUP1"] == inc["CBS:" + pd.read_csv(b.bronze_dir / "cbs_customer.csv", dtype=str).iloc[5]["CUST_ID"]]
    assert inc["CBS:CBNEWPER1"] not in set(base.values())
    same = [r for r in base if r in inc and base[r] == inc[r]]
    assert len(same) / len(base) > 0.97                       # UCICs stable
    g = b.read_table(f"golden_{D}")
    assert g[g.is_current].golden_id.is_unique and len(g) > g.is_current.sum()


def test_incremental_spark_with_no_changes_is_a_noop(stores):
    """Empty delta (nothing added/changed/removed) must not crash and must not churn UCICs or SCD-2 history."""
    from mdm.spark.pipeline import run_domain_spark
    _, b = stores
    run_domain_spark(D, "incremental", b)                      # absorb anything pending from the previous test
    before = dict(zip(*[current(b.read_table(f"xref_{D}"))[c] for c in ("rid", "golden_id")]))
    n_golden = len(b.read_table(f"golden_{D}"))
    out = run_domain_spark(D, "incremental", b)
    assert out["blocking"]["added"] == out["blocking"]["changed"] == out["blocking"]["removed"] == 0
    assert out["identity"]["new_ids"] == 0 and out["identity"]["merges"] == 0 and out["identity"]["splits"] == 0
    assert out["survivorship"]["scd2"] == {"inserted": 0, "updated": 0, "closed": 0}
    after = dict(zip(*[current(b.read_table(f"xref_{D}"))[c] for c in ("rid", "golden_id")]))
    assert after == before and len(b.read_table(f"golden_{D}")) == n_golden


@pytest.mark.parametrize("domain", [d for d in list_domain_files() if d != D])
def test_every_other_domain_runs_on_spark_from_config_alone(stores, domain):
    from mdm.spark.pipeline import run_domain_spark
    a, b = stores
    for d in ("product", "branch"):                           # needed by account relationships
        if d != domain:
            run_domain(d, "full", a)
            run_domain_spark(d, "full", b)
    run_domain(domain, "full", a)
    out = run_domain_spark(domain, "full", b)
    assert partition(a, domain) == partition(b, domain)
    assert out["identity"]["clusters"] == len(current(b.read_table(f"golden_{domain}")))
    if domain == "account":
        assert set(b.read_table("mdm_relationship").rel_type) >= {"ACCOUNT_PRODUCT", "ACCOUNT_BRANCH"}
