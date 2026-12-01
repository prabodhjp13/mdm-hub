"""Local-mode SparkSession factory (Databricks/CDP supply their own session: pass it in instead)."""
from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

_spark: SparkSession | None = None


def get_spark(app: str = "mdm-hub", shuffle_partitions: int | None = None) -> SparkSession:
    global _spark
    if _spark is not None:
        return _spark
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    b = (SparkSession.builder.master(os.environ.get("MDM_SPARK_MASTER", "local[*]")).appName(app)
         .config("spark.ui.enabled", "false")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions or os.environ.get("MDM_SHUFFLE", "8")))
         .config("spark.sql.adaptive.enabled", "true")               # AQE + skew-join
         .config("spark.sql.adaptive.skewJoin.enabled", "true")
         .config("spark.sql.ansi.enabled", "false")                  # Spark 4 default is ANSI: keep NULL-on-bad-cast
         .config("spark.sql.execution.arrow.pyspark.enabled", "true")
         .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
         .config("spark.sql.session.timeZone", "UTC"))
    _spark = b.getOrCreate()
    _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def stop() -> None:
    global _spark
    if _spark is not None:
        _spark.stop()
        _spark = None
