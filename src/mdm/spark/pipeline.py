"""Spark orchestration: same stages, tables and audit trail as mdm.pipeline, executed with PySpark.

Distributed: standardise, block index, pair generation, scoring, connected components, golden-record build.
Driver-side (metadata-sized): UCIC allocation (needs rid→cluster + a few columns), SCD-2 merge of xref/golden,
steward-task sync, relationships. Tables are written as Parquet directories (Delta when MDM_FORMAT=delta and
delta-spark is configured on the session)."""
from __future__ import annotations

import os
import shutil
import uuid

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mdm.core.store import Store, now
from mdm.identity import allocate
from mdm.incremental import affected_golden_ids
from mdm.io import current, scd2_apply
from mdm.match import PAIR_COLS
from mdm.pipeline import XREF_COLS, Run, _ts_run, impact_report, prepare_cfg
from mdm.relationship import build_relationships
from mdm.steward import load_decisions, load_overrides, sync_tasks

from . import blocking, cluster, scoring, standardise, survivorship
from .session import get_spark


def _use_arrow_writer() -> bool:
    """Spark's Parquet writer needs Hadoop winutils.exe on Windows. Without it (no HADOOP_HOME) each task writes its
    partition with pyarrow instead - same Parquet format, still distributed, no Hadoop native code."""
    return os.name == "nt" and not os.environ.get("HADOOP_HOME")


def _arrow_type(t):
    import pyarrow as pa
    from pyspark.sql import types as T
    if isinstance(t, T.StringType):
        return pa.string()
    if isinstance(t, (T.LongType,)):
        return pa.int64()
    if isinstance(t, T.IntegerType):
        return pa.int32()
    if isinstance(t, T.DoubleType):
        return pa.float64()
    if isinstance(t, T.BooleanType):
        return pa.bool_()
    if isinstance(t, T.TimestampType):
        return pa.timestamp("us", tz="UTC")
    if isinstance(t, T.ArrayType):
        return pa.list_(_arrow_type(t.elementType))
    raise TypeError(f"no arrow mapping for {t}")


def _write_parquet_dir(df: DataFrame, path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    path = str(path)
    os.makedirs(path, exist_ok=True)

    def part(batches):
        writer, n = None, 0
        for b in batches:
            if b.num_rows == 0:
                continue
            if writer is None:
                writer = pq.ParquetWriter(os.path.join(path, f"part-{uuid.uuid4().hex}.parquet"), b.schema)
            writer.write_batch(b)
            n += b.num_rows
        if writer:
            writer.close()
        yield pa.RecordBatch.from_pydict({"n": [n]}, schema=pa.schema([("n", pa.int64())]))

    df.mapInArrow(part, "n long").collect()
    if not any(f.endswith(".parquet") for f in os.listdir(path)):       # empty result: keep the schema
        schema = pa.schema([(f.name, _arrow_type(f.dataType)) for f in df.schema.fields])
        pq.write_table(schema.empty_table(), os.path.join(path, "part-empty.parquet"))


def save(store: Store, name: str, df: DataFrame) -> DataFrame:
    """Write via a temp dir then swap, so a table can safely be rebuilt from its own previous version."""
    tmp = store.warehouse_dir / f"{name}.__tmp__"
    if tmp.exists():
        shutil.rmtree(tmp)
    if _use_arrow_writer():
        _write_parquet_dir(df, tmp)
    else:
        df.write.mode("overwrite").parquet(str(tmp))
    final = store._path(name)
    if final.is_dir():
        shutil.rmtree(final)
    elif final.exists():
        final.unlink()
    tmp.rename(final)
    return read_parquet(df.sparkSession, final)


def read_parquet(spark: SparkSession, path) -> DataFrame:
    """Read a Parquet table written by pandas (single file) or Spark/pyarrow (directory of parts). Part files are
    listed in Python and passed explicitly: Hadoop's directory listing needs native Windows libs we do not have."""
    path = str(path)
    if os.path.isdir(path):
        files = sorted(os.path.join(path, f) for f in os.listdir(path) if f.endswith(".parquet"))
        return spark.read.parquet(*files)
    return spark.read.parquet(path)


def load(spark: SparkSession, store: Store, name: str) -> DataFrame:
    return read_parquet(spark, store._path(name))


def _empty_pairs(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([], "id_a string, id_b string, score double, rule_id string, method string, "
                                     "decision string, sims string, explanation string, run_id string")


def run_domain_spark(domain: str, mode: str = "full", store: Store | None = None, config_version: int | None = None,
                     cfg: dict | None = None, user: str = "system", sample: float | None = None,
                     spark: SparkSession | None = None) -> dict:
    store = store or Store()
    spark = spark or get_spark()
    spark.catalog.clearCache()   # cached plans are keyed by plan shape, so a re-run over changed bronze files would
    #                              otherwise be served stale cached data
    cfg, version = prepare_cfg(store, domain, cfg, config_version)
    run = Run(store, domain, _ts_run(), version, mode + "+spark")
    rid_, ts = run.run_id, now()
    maxb = cfg["blocking"].get("max_block_size", 1000)
    must, cannot = load_decisions(store, domain)
    prior_xref_all = store.read_or_empty(f"xref_{domain}", XREF_COLS + ["valid_from", "valid_to", "is_current", "row_hash"])
    prior_xref = current(prior_xref_all)
    delta = None

    if mode == "recluster":
        with run.stage("load") as s:
            std = load(spark, store, f"std_{domain}")
            pairs = load(spark, store, f"match_pair_{domain}")
            s["rows_out"] = std.count()
    else:
        with run.stage("standardise") as s:
            std = standardise.standardise_domain(spark, cfg, store, sample).cache()
            n = std.count()
            s["rows_out"] = n
            s["detail"] = {"avg_dq_score": round(float(std.agg(F.avg("dq_score")).first()[0] or 0), 4)}
        if mode == "incremental":
            if not store.has_table(f"std_{domain}"):
                raise RuntimeError("no previous full run: run mode=full first")
            prior_std = load(spark, store, f"std_{domain}")
            old_h = prior_std.select("rid", F.col("row_hash").alias("oh"))
            added = std.join(old_h, "rid", "left_anti").select("rid")
            changed = std.join(old_h, "rid").where("row_hash <> oh").select("rid")
            removed = old_h.join(std.select("rid"), "rid", "left_anti").select("rid")
            delta = {k: {r.rid for r in df.collect()} for k, df in
                     (("added", added), ("changed", changed), ("removed", removed))}
            touched = added.unionByName(changed).distinct()
            with run.stage("blocking") as s:
                old_idx = load(spark, store, f"block_index_{domain}")
                new_part = blocking.build_block_index(std.join(touched, "rid", "left_semi"), cfg)
                index = blocking.update_block_index(old_idx, new_part, touched.unionByName(removed).distinct())
                index = save(store, f"block_index_{domain}", index)
                cand = blocking.generate_pairs(index, maxb, delta_rids=touched)
                s["rows_in"], s["rows_out"] = touched.count(), cand.count()
                s["detail"] = {k: len(v) for k, v in delta.items()}
            with run.stage("scoring") as s:
                new_pairs = scoring.score_pairs(cfg, std, cand, rid_, must, cannot).cache()
                old_pairs = load(spark, store, f"match_pair_{domain}") if store.has_table(f"match_pair_{domain}") \
                    else _empty_pairs(spark)
                dead = touched.unionByName(removed).distinct().select(F.col("rid").alias("_t"))
                keep = (old_pairs.join(dead, old_pairs.id_a == dead._t, "left_anti")
                        .join(dead, old_pairs.id_b == dead._t, "left_anti"))
                pairs = keep.unionByName(new_pairs)
                s["rows_in"], s["rows_out"] = cand.count(), new_pairs.count()
        else:
            with run.stage("blocking") as s:
                index = save(store, f"block_index_{domain}", blocking.build_block_index(std, cfg))
                stats = blocking.block_stats(index, maxb)
                cand = blocking.generate_pairs(index, maxb).cache()
                s["rows_in"], s["rows_out"] = std.count(), cand.count()
                s["detail"] = stats
            with run.stage("scoring") as s:
                pairs = scoring.score_pairs(cfg, std, cand, rid_, must, cannot).cache()
                dec = {r["decision"]: r["count"] for r in pairs.groupBy("decision").count().collect()}
                s["rows_in"], s["rows_out"] = cand.count(), sum(dec.values())
                s["detail"] = {"decisions": dec}
        pairs = save(store, f"match_pair_{domain}", pairs)
        std = save(store, f"std_{domain}", std)

    with run.stage("clustering") as s:
        clusters, cstats = cluster.cluster(spark, std, pairs, cfg, must, cannot)
        clusters = clusters.cache()
        s["rows_in"], s["rows_out"] = pairs.count(), cstats["clusters"]
        s["detail"] = cstats

    with run.stage("identity") as s:      # driver-side: rid -> cluster is the only input
        cl_pd = clusters.select("rid", "cluster_key", F.col("cluster_size").cast("long"), "oversized").toPandas()
        std_pd = std.select("rid", "src_system", "src_record_id", "priority").toPandas()
        xref_new, istats = allocate(store, cfg, cl_pd, std_pd, prior_xref, rid_)
        xref_new = xref_new.merge(std_pd[["rid", "src_system", "src_record_id"]], on="rid").merge(
            cl_pd[["rid", "cluster_size"]], on="rid")[XREF_COLS]
        xref_all, xs = scd2_apply(prior_xref_all if len(prior_xref_all) else None, xref_new, "rid",
                                  ["golden_id", "cluster_key", "cluster_size"], ts)
        store.write_table(f"xref_{domain}", xref_all)
        s["rows_in"], s["rows_out"] = len(cl_pd), istats["clusters"]
        s["detail"] = {**istats, "xref": xs}

    with run.stage("survivorship") as s:
        overrides = load_overrides(store, domain)
        prior_golden = store.read_or_empty(f"golden_{domain}", ["golden_id", "is_current"])
        scope = None
        if mode == "incremental" and len(prior_golden):
            scope = affected_golden_ids(prior_xref, xref_new, delta) | {g for g, _ in overrides}
        xref_sp = spark.createDataFrame(xref_new[["rid", "golden_id"]])
        only = spark.createDataFrame([(g,) for g in scope], "golden_id string") if scope is not None else None
        golden = survivorship.build_golden_spark(cfg, std, xref_sp, overrides, only).toPandas()
        scope_keys = None
        if scope is not None and len(prior_golden):
            scope_keys = scope | (set(current(prior_golden).golden_id) - set(xref_new.golden_id))
        tracked = [c for c in golden.columns if c != "golden_id"] if len(golden) else []
        gold_all, gs = scd2_apply(prior_golden if len(prior_golden) else None, golden, "golden_id", tracked, ts, scope_keys)
        store.write_table(f"golden_{domain}", gold_all)
        s["rows_in"], s["rows_out"] = len(std_pd), len(golden)
        s["detail"] = {"scd2": gs, "rebuilt_all": scope is None}

    with run.stage("stewardship") as s:
        review = pairs.where("decision = 'REVIEW'").toPandas()
        for c in PAIR_COLS:
            if c not in review.columns:
                review[c] = None
        big = cl_pd[cl_pd.oversized]
        s["detail"] = sync_tasks(store, cfg, review, big, rid_)

    if cfg.get("relationships"):
        with run.stage("relationships") as s:
            s["rows_out"] = build_relationships(store, cfg, rid_)

    if mode == "full" and len(prior_xref):
        run.summary["impact"] = impact_report(store, cfg, prior_xref, xref_new, prior_golden, golden, istats, rid_)
    run.summary["identity"] = istats
    run.summary["records"] = len(std_pd)
    run.summary["engine"] = "spark"
    spark.catalog.clearCache()
    store.audit(user, f"RUN_{mode.upper()}_SPARK", domain, rid_)
    return run.summary
