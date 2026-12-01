"""Stage 2 on Spark: persisted block index + hash-partitioned self-join with the block-size guard."""
from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

INDEX_COLS = ["key_no", "block_key_hash", "rid"]


def _component(comp: str, cols: set[str]) -> Column:
    m = re.fullmatch(r"(.+)_first(\d+)", comp)
    if m and m.group(1) in cols:
        return F.substring(F.col(m.group(1)), 1, int(m.group(2)))
    return F.col(comp)


def build_block_index(std: DataFrame, cfg: dict) -> DataFrame:
    cols = set(std.columns)
    parts = []
    for no, key in enumerate(cfg["blocking"]["keys"]):
        comps = [_component(c, cols) for c in key]
        ok = comps[0].isNotNull()
        for c in comps[1:]:
            ok = ok & c.isNotNull()
        parts.append(std.where(ok).select(F.lit(no).alias("key_no"),
                                          F.xxhash64(F.lit(no), *comps).alias("block_key_hash"), "rid"))
    idx = parts[0]
    for p in parts[1:]:
        idx = idx.unionByName(p)
    return idx.dropDuplicates()


def update_block_index(old: DataFrame, new_part: DataFrame, drop_rids: DataFrame) -> DataFrame:
    keep = old.join(drop_rids, "rid", "left_anti")
    return keep.unionByName(new_part).dropDuplicates()


def block_stats(index: DataFrame, max_block_size: int) -> dict:
    sizes = index.groupBy("key_no", "block_key_hash").count().where("count >= 2")
    ok = sizes.where(F.col("count") <= max_block_size)
    agg = ok.agg(F.sum(F.col("count") * (F.col("count") - 1) / 2).alias("pairs")).first()["pairs"] or 0
    bad = sizes.where(F.col("count") > max_block_size).count()
    return {"blocks": sizes.count(), "oversized_blocks": bad, "estimated_pairs": int(agg)}


def generate_pairs(index: DataFrame, max_block_size: int, delta_rids: DataFrame | None = None) -> DataFrame:
    """Candidate pairs (id_a < id_b), de-duplicated across keys. Blocks larger than max_block_size are skipped
    (which also bounds join skew); AQE's skew-join handling covers the rest. With delta_rids only pairs touching a
    delta record are produced."""
    sizes = index.groupBy("key_no", "block_key_hash").count().where(
        (F.col("count") >= 2) & (F.col("count") <= max_block_size)).select("key_no", "block_key_hash")
    idx = index.join(sizes, ["key_no", "block_key_hash"])
    a, b = idx.alias("a"), idx.alias("b")
    pairs = a.join(b, (F.col("a.key_no") == F.col("b.key_no")) &
                   (F.col("a.block_key_hash") == F.col("b.block_key_hash")) & (F.col("a.rid") < F.col("b.rid")))
    pairs = pairs.select(F.col("a.rid").alias("id_a"), F.col("b.rid").alias("id_b")).dropDuplicates()
    if delta_rids is not None:
        d = delta_rids.select(F.col("rid").alias("_d")).distinct()
        left = pairs.join(d, pairs.id_a == d._d, "left_semi")
        right = pairs.join(d, pairs.id_b == d._d, "left_semi")
        pairs = left.unionByName(right).dropDuplicates()
    return pairs
