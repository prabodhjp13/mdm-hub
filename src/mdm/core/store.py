"""Storage layer.

Tables are Parquet files (Delta-compatible layout: one folder-less file per table here;
swap `read_table` / `write_table` for Delta on Databricks). Operational/audit state
(config versions, steward tasks/decisions, run audit, sequences, lineage) lives in SQLite.
"""
from __future__ import annotations

import shutil
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from . import paths

SCHEMA = """
CREATE TABLE IF NOT EXISTS mdm_config(
  domain TEXT, version INTEGER, status TEXT, maker TEXT, checker TEXT,
  yaml TEXT, comment TEXT, created_ts TEXT, updated_ts TEXT, PRIMARY KEY(domain, version));
CREATE TABLE IF NOT EXISTS mdm_run_audit(
  run_id TEXT, domain TEXT, stage TEXT, status TEXT, rows_in INTEGER, rows_out INTEGER,
  seconds REAL, config_version INTEGER, started_ts TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS mdm_sequence(name TEXT PRIMARY KEY, value INTEGER);
CREATE TABLE IF NOT EXISTS golden_id_lineage(
  domain TEXT, old_id TEXT, new_id TEXT, action TEXT, run_id TEXT, ts TEXT);
CREATE TABLE IF NOT EXISTS golden_status(
  domain TEXT, golden_id TEXT, status TEXT, created_run TEXT, created_ts TEXT, merged_into TEXT,
  PRIMARY KEY(domain, golden_id));
CREATE TABLE IF NOT EXISTS steward_task(
  task_id INTEGER PRIMARY KEY AUTOINCREMENT, domain TEXT, task_type TEXT, id_a TEXT, id_b TEXT,
  cluster_key TEXT, score REAL, status TEXT, assignee TEXT, decision TEXT, comments TEXT,
  created_ts TEXT, due_ts TEXT, decided_by TEXT, decided_ts TEXT, run_id TEXT, payload TEXT);
CREATE TABLE IF NOT EXISTS steward_decision(
  domain TEXT, id_a TEXT, id_b TEXT, decision TEXT, decided_by TEXT, decided_ts TEXT,
  PRIMARY KEY(domain, id_a, id_b));
CREATE TABLE IF NOT EXISTS steward_override(
  domain TEXT, golden_id TEXT, attr TEXT, value TEXT, set_by TEXT, set_ts TEXT,
  PRIMARY KEY(domain, golden_id, attr));
CREATE TABLE IF NOT EXISTS audit_log(ts TEXT, user TEXT, action TEXT, domain TEXT, detail TEXT);
"""


def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")


class Store:
    def __init__(self, data_dir: str | Path | None = None):
        self.data_dir = Path(data_dir) if data_dir else paths.DATA_DIR
        self.bronze_dir = self.data_dir / "bronze"
        self.warehouse_dir = self.data_dir / "warehouse"
        self.truth_dir = self.data_dir / "truth"
        for d in (self.bronze_dir, self.warehouse_dir, self.truth_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.db_file = self.data_dir / "mdm.db"
        self._lock = threading.RLock()
        with self.conn() as c:
            c.executescript(SCHEMA)

    # ---- sqlite -----------------------------------------------------------------
    @contextmanager
    def conn(self):
        with self._lock:
            c = sqlite3.connect(self.db_file, timeout=30)
            c.row_factory = sqlite3.Row
            try:
                yield c
                c.commit()
            finally:
                c.close()

    def query(self, sql: str, params: tuple = ()) -> pd.DataFrame:
        with self.conn() as c:
            return pd.read_sql_query(sql, c, params=params)

    def execute(self, sql: str, params: tuple = ()) -> None:
        with self.conn() as c:
            c.execute(sql, params)

    def audit(self, user: str, action: str, domain: str = "", detail: str = "") -> None:
        self.execute("INSERT INTO audit_log VALUES(?,?,?,?,?)", (now(), user, action, domain, detail))

    def next_ids(self, series: str, n: int) -> range:
        """Collision-safe sequence: reserves n values atomically; IDs are never reused."""
        with self.conn() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT value FROM mdm_sequence WHERE name=?", (series,)).fetchone()
            start = (row["value"] if row else 0) + 1
            c.execute("INSERT OR REPLACE INTO mdm_sequence VALUES(?,?)", (series, start + n - 1))
        return range(start, start + n)

    # ---- tables (parquet) --------------------------------------------------------
    def _path(self, name: str) -> Path:
        return self.warehouse_dir / f"{name}.parquet"

    def has_table(self, name: str) -> bool:
        return self._path(name).exists()

    def read_table(self, name: str) -> pd.DataFrame:
        return pd.read_parquet(self._path(name))

    def write_table(self, name: str, df: pd.DataFrame) -> None:
        p = self._path(name)
        if p.is_dir():                       # a Spark-written table is a directory of part files
            shutil.rmtree(p)
        df.to_parquet(p, index=False)

    def read_or_empty(self, name: str, columns: list[str]) -> pd.DataFrame:
        return self.read_table(name) if self.has_table(name) else pd.DataFrame(columns=columns)

    # ---- bronze ------------------------------------------------------------------
    def read_bronze(self, table: str) -> pd.DataFrame:
        """`bronze.cbs_customer` -> bronze/cbs_customer.(parquet|csv). Everything read as text."""
        name = table.split(".")[-1]
        pq, csv = self.bronze_dir / f"{name}.parquet", self.bronze_dir / f"{name}.csv"
        if pq.exists():
            df = pd.read_parquet(pq).astype(object)
        elif csv.exists():
            df = pd.read_csv(csv, dtype=str, keep_default_na=False).astype(object)
        else:
            raise FileNotFoundError(f"bronze table not found: {table} (looked in {self.bronze_dir})")
        df = df.replace({"": None})
        return df.where(df.notna(), None)
