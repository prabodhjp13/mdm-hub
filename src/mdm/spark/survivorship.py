"""Stage 6 on Spark: one applyInPandas call per golden ID running the same rule chains as the pandas engine
(simple rules could be rewritten as max_by/min_by windows; the grouped-pandas form keeps custom plugins working)."""
from __future__ import annotations

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.types import LongType, StringType, StructField, StructType

from mdm.survivorship import build_golden, golden_attributes


def golden_schema(cfg: dict) -> StructType:
    f = [StructField("golden_id", StringType()), StructField("domain", StringType()),
         StructField("member_count", LongType()), StructField("member_systems", StringType())]
    for name, _, _ in golden_attributes(cfg):
        f += [StructField(name, StringType()), StructField(f"{name}__src_system", StringType()),
              StructField(f"{name}__src_record_id", StringType()), StructField(f"{name}__rule", StringType())]
    return StructType(f)


def build_golden_spark(cfg: dict, std: DataFrame, xref: DataFrame, overrides: dict, only_ids: DataFrame | None = None) -> DataFrame:
    """xref(rid, golden_id). Returns the golden DataFrame (not yet SCD-2)."""
    schema = golden_schema(cfg)
    needed = {"rid", "src_system", "src_record_id", "priority", "last_updated_ts", "dq_score"} | \
        {s for _, s, _ in golden_attributes(cfg)}
    from mdm.core.config import spec
    for _, _, ch in golden_attributes(cfg):
        for r in ch:
            if spec(r)[0] == "highest_quality" and spec(r)[1]:
                needed.add(spec(r)[1])
    cols = [c for c in std.columns if c in needed]
    j = std.select(*cols).join(xref.select("rid", "golden_id"), "rid")
    if only_ids is not None:
        j = j.join(only_ids, "golden_id", "left_semi")
    names = [c.name for c in schema]

    def fn(pdf: pd.DataFrame) -> pd.DataFrame:
        pdf = pdf.copy()
        out = build_golden(cfg, pdf, pdf[["rid", "golden_id"]], overrides)
        out = out.reindex(columns=names)
        return out.astype(object).where(out.notna(), None)

    return j.groupBy("golden_id").applyInPandas(fn, schema)
