"""Stage 1 on Spark. Native Column expressions when a transform chain allows it, otherwise one Arrow
pandas UDF per attribute that reuses the exact registered Python transforms (memoised on unique values),
so results match the pandas engine."""
from __future__ import annotations

import re

import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StringType

from mdm.core.config import spec
from mdm.core.store import Store
from mdm.standardise import transforms as T
from mdm.standardise.engine import _DERIVE_FN, _split_args, apply_chain, derived_key_name


def _strip(c: Column) -> Column:
    """Python str.strip() semantics (all whitespace), unlike Spark's trim() which only strips spaces."""
    return F.regexp_replace(c, r"^\s+|\s+$", "")


def _nn(c: Column) -> Column:
    return F.when(c == "", F.lit(None)).otherwise(c)


def _native(name: str, arg, c: Column) -> Column | None:
    """Spark expression equivalent to the Python transform, or None if there is no native form."""
    if name == "trim":
        return _nn(_strip(c))
    if name == "upper":
        return F.upper(c)
    if name == "lower":
        return F.lower(c)
    if name == "collapse_spaces":
        return _nn(_strip(F.regexp_replace(c, r"\s+", " ")))
    if name == "strip_control_chars":
        return _nn(F.regexp_replace(c, r"[\x00-\x1f\x7f]", ""))
    if name == "strip_separators":
        return _nn(F.regexp_replace(c, r"[\s\-/.]", ""))
    if name == "digits_only":
        return _nn(F.regexp_replace(c, r"\D", ""))
    if name == "regex_validate":
        return F.when(c.rlike(f"^(?:{arg})$"), c)
    return None


def chain_expr(chain: list, c: Column) -> Column | None:
    for t in chain:
        name, arg = spec(t)
        nxt = _native(name, arg, c)
        if nxt is None:
            return None
        c = nxt
    return c


def _udf_for(chain: list):
    @pandas_udf(StringType())
    def run(s: pd.Series) -> pd.Series:
        return apply_chain(s, chain)
    return run


def _key_udf(kind: str):
    fn = T.phonetic_key if kind == "phonetic" else T.token_sort_key

    @pandas_udf(StringType())
    def run(s: pd.Series) -> pd.Series:
        vals = s.astype(object).where(s.notna(), None)
        memo = {u: fn(u) for u in pd.unique(vals.dropna())}
        return pd.Series([memo.get(v) if v is not None else None for v in vals], index=s.index, dtype=object)
    return run


def _derive_col(df: DataFrame, expr: str) -> Column:
    cols = {c.upper(): c for c in df.columns}
    m = _DERIVE_FN.match(expr)
    if not m:
        c = cols.get(expr.strip().upper())
        return F.col(c) if c else F.lit(None).cast("string")
    fn, args = m.group(1).lower(), _split_args(m.group(2))
    if fn == "concat_ws":
        sep, args = args[0].strip("'\""), args[1:]
        parts = [_nn(_strip(F.col(cols[a.upper()]))) for a in args if a.upper() in cols]
        return _nn(F.concat_ws(sep, *parts)) if parts else F.lit(None).cast("string")
    parts = [F.col(cols[a.upper()]) for a in args if a.upper() in cols]
    return F.coalesce(*parts) if parts else F.lit(None).cast("string")


def _raw_col(df: DataFrame, attr: dict, system: str) -> Column:
    if attr.get("derive"):
        return _derive_col(df, attr["derive"])
    colname = (attr.get("source_cols") or {}).get(system, attr["name"].upper())
    cols = {c.upper(): c for c in df.columns}
    c = cols.get(colname.upper())
    return F.col(c).cast("string") if c else F.lit(None).cast("string")


def read_bronze(spark: SparkSession, store: Store, table: str) -> DataFrame:
    name = table.split(".")[-1]
    pq, csv = store.bronze_dir / f"{name}.parquet", store.bronze_dir / f"{name}.csv"
    if pq.exists():
        df = spark.read.parquet(str(pq))
    elif csv.exists():
        df = spark.read.option("header", True).option("multiLine", False).csv(str(csv))   # all columns string
    else:
        raise FileNotFoundError(f"bronze table not found: {table}")
    return df.select([F.when(F.col(c).cast("string") == "", F.lit(None)).otherwise(F.col(c).cast("string")).alias(c)
                      for c in df.columns])


def standardise_system(cfg: dict, system: dict, raw: DataFrame) -> DataFrame:
    cols_ci = {c.upper(): c for c in raw.columns}
    out = {
        "src_system": F.lit(system["name"]),
        "src_record_id": F.col(cols_ci[system["id_col"].upper()]).cast("string"),
        "priority": F.lit(system["priority"]).cast("long"),
    }
    upd = cols_ci.get((system.get("updated_col") or "LAST_UPDATED_TS").upper())
    out["last_updated_ts"] = F.to_timestamp(F.col(upd)) if upd else F.lit(None).cast("timestamp")
    flags, populated, n_dq = [], [], 0
    sel = [v.alias(k) for k, v in out.items()]
    for a in cfg["attributes"]:
        name = a["name"]
        raw_c = _raw_col(raw, a, system["name"])
        chain = a.get("standardise", [])
        std_c = chain_expr(chain, raw_c) if chain else raw_c
        if std_c is None:
            std_c = _udf_for(chain)(raw_c)
        if not a.get("sensitive"):
            sel.append(raw_c.alias(f"{name}_raw"))
        sel.append(std_c.alias(name))
        if chain:
            flags.append(F.when(raw_c.isNotNull() & (_strip(raw_c) != "") & std_c.isNull(), F.lit(f"invalid_{name}")))
        for dk in a.get("derived_keys", []):
            sel.append(_key_udf(spec(dk)[0])(std_c).alias(derived_key_name(name, dk)))
        if a.get("dq", True):
            n_dq += 1
            populated.append(F.when(std_c.isNotNull(), 1).otherwise(0))
    sel.append(F.filter(F.array(*flags), lambda x: x.isNotNull()).alias("dq_flags") if flags
               else F.array().cast("array<string>").alias("dq_flags"))
    sel.append(F.round(sum(populated) / F.lit(max(n_dq, 1)), 4).alias("dq_score"))
    return raw.select(*sel)


def standardise_domain(spark: SparkSession, cfg: dict, store: Store, sample: float | None = None, seed: int = 7) -> DataFrame:
    parts = []
    for system in cfg["source_systems"]:
        raw = read_bronze(spark, store, system["table"])
        if sample and sample < 1:
            raw = raw.sample(fraction=sample, seed=seed)
        parts.append(standardise_system(cfg, system, raw))
    std = parts[0]
    for p in parts[1:]:
        std = std.unionByName(p)
    std = std.withColumn("rid", F.concat_ws(":", "src_system", "src_record_id")).dropDuplicates(["rid"])
    attr_cols = [a["name"] for a in cfg["attributes"]]
    return std.withColumn("row_hash", F.xxhash64(*[F.col(c) for c in attr_cols]))
