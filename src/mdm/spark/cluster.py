"""Stage 4 on Spark: connected components by iterative min-label propagation (checkpointed each round).

Over-merge guards need ordering/state that connected components cannot express, so they run as a second pass:
components holding two different valid strong IDs, a steward cannot-link pair, or more than max_cluster_size
members are re-clustered with the exact pandas conflict-aware algorithm on the driver. These are expected to be
a tiny fraction of components (the stats report how many)."""
from __future__ import annotations

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from mdm.cluster import cluster_records


def connected_components(spark: SparkSession, vertices: DataFrame, edges: DataFrame, max_iter: int = 60) -> DataFrame:
    """vertices(rid), edges(id_a,id_b) -> (rid, cluster_key = smallest rid in component)."""
    lab = vertices.select("rid", F.col("rid").alias("label")).localCheckpoint()
    if edges.rdd.isEmpty():
        return lab
    e = edges.select(F.col("id_a").alias("src"), F.col("id_b").alias("dst"))
    e = e.unionByName(e.select(F.col("dst").alias("src"), F.col("src").alias("dst"))).distinct().localCheckpoint()
    for _ in range(max_iter):
        nb = (e.join(lab.select(F.col("rid").alias("dst"), F.col("label").alias("nl")), "dst")
              .groupBy("src").agg(F.min("nl").alias("nl")))
        new = (lab.join(nb, lab.rid == nb.src, "left")
               .select("rid", F.least(F.col("label"), F.coalesce(F.col("nl"), F.col("label"))).alias("label"))
               .localCheckpoint())
        changed = new.join(lab.select("rid", F.col("label").alias("old")), "rid").where("label <> old").limit(1).count()
        lab = new
        if changed == 0:
            break
    return lab


def cluster(spark: SparkSession, std: DataFrame, pairs: DataFrame, cfg: dict, must: set, cannot: set) -> tuple[DataFrame, dict]:
    cl = cfg["clustering"]
    strong = cl.get("strong_id_attrs", [])
    max_size = cl.get("max_cluster_size", 50)
    min_edge = cl.get("min_edge_score", 0.0)
    verts = std.select("rid")
    good = pairs.where(F.col("decision").isin("AUTO_MATCH", "MUST_LINK") & (F.col("score") >= min_edge))
    edges = good.select("id_a", "id_b")
    if must:
        mdf = spark.createDataFrame(sorted(must), "id_a string, id_b string")
        edges = edges.unionByName(mdf).distinct()
    cc = connected_components(spark, verts, edges).withColumnRenamed("label", "cluster_key").localCheckpoint()

    # --- detect components that need the guarded algorithm ------------------------------------------
    sized = cc.withColumn("cluster_size", F.count("*").over(Window.partitionBy("cluster_key")))
    bad = cc.join(sized.where(F.col("cluster_size") > max_size).select("cluster_key").distinct(), "cluster_key").select("cluster_key")
    flagged = [bad]
    for a in strong:
        multi = (cc.join(std.select("rid", a), "rid").where(F.col(a).isNotNull())
                 .groupBy("cluster_key").agg(F.countDistinct(a).alias("n")).where("n > 1").select("cluster_key"))
        flagged.append(multi)
    if cannot:
        cdf = spark.createDataFrame(sorted(cannot), "ca string, cb string")
        k = cc.select(F.col("rid").alias("ca"), F.col("cluster_key").alias("ka"))
        k2 = cc.select(F.col("rid").alias("cb"), F.col("cluster_key").alias("kb"))
        both = cdf.join(k, "ca").join(k2, "cb").where("ka = kb").select(F.col("ka").alias("cluster_key"))
        flagged.append(both)
    prob = flagged[0]
    for f in flagged[1:]:
        prob = prob.unionByName(f)
    prob_keys = [r.cluster_key for r in prob.distinct().collect()]

    stats = {"guarded_components": len(prob_keys), "edges_used": None, "edges_refused_conflict": 0}
    clusters = sized.select("rid", "cluster_key", "cluster_size")
    if prob_keys:
        keys_df = spark.createDataFrame([(k,) for k in prob_keys], "cluster_key string")
        members = cc.join(keys_df, "cluster_key").select("rid")
        sub_std = std.join(members, "rid", "left_semi").toPandas()
        sub_pairs = pairs.join(members.select(F.col("rid").alias("id_a")), "id_a", "left_semi") \
                         .join(members.select(F.col("rid").alias("id_b")), "id_b", "left_semi").toPandas()
        ids = set(sub_std.rid)
        res, st = cluster_records(sub_std, sub_pairs, cfg,
                                  {p for p in must if p[0] in ids and p[1] in ids},
                                  {p for p in cannot if p[0] in ids and p[1] in ids})
        stats["edges_refused_conflict"] = st["edges_refused_conflict"]
        fixed = spark.createDataFrame(res[["rid", "cluster_key", "cluster_size"]])
        clusters = clusters.join(members, "rid", "left_anti").unionByName(
            fixed.select("rid", "cluster_key", F.col("cluster_size").cast("long")))
    clusters = clusters.withColumn("oversized", F.col("cluster_size") > max_size)
    stats["clusters"] = clusters.select("cluster_key").distinct().count()
    stats["oversized_clusters"] = clusters.where("oversized").select("cluster_key").distinct().count()
    return clusters, stats
