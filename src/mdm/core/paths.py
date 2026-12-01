"""Filesystem layout. Override the root with MDM_HOME."""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(os.environ.get("MDM_HOME") or Path(__file__).resolve().parents[3])
CONFIG_DIR = ROOT / "config"
DOMAINS_DIR = CONFIG_DIR / "domains"
REFERENCE_DIR = CONFIG_DIR / "reference"
SCHEMA_FILE = CONFIG_DIR / "schema" / "domain.schema.json"
DATA_DIR = Path(os.environ.get("MDM_DATA") or ROOT / "data")
BRONZE_DIR = DATA_DIR / "bronze"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
TRUTH_DIR = DATA_DIR / "truth"
DB_FILE = DATA_DIR / "mdm.db"
