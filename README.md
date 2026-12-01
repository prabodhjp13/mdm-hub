# MDM Hub – UCIC & multi-domain golden record engine

Implements `project.md`: a **configuration-driven** MDM engine (standardise → block → score → cluster →
UCIC allocation → survivorship), a **Streamlit** configuration/stewardship app, a lookup **REST API**, and a
synthetic Indian-banking data generator. Seven domains ship as YAML only (Customer individual / non-individual,
Product, Branch, Account, Employee, Counterparty) – **a new domain is a new YAML, no code changes.**

## Quick start

```powershell
pip install -e ".[app,api,dev]"
python tools/synth_data.py --all --entities 10000      # bronze CSVs + ground truth under data/
python -m mdm.cli init                                 # register config/domains/*.yaml as ACTIVE v1
python -m mdm.cli run --domain customer_individual     # then product, branch, ... account (needs product+branch+customer)
python -m mdm.cli evaluate --domain customer_individual
streamlit run app/Home.py                              # dev login: pick a role in the sidebar
uvicorn mdm.api.app:app --port 8000                    # GET /v1/customer_individual/golden/<UCIC>
pytest                                                 # 100+ tests (unit + end-to-end + headless UI)
python -m mdm.cli run --domain customer_individual --engine spark   # same pipeline on PySpark (local[*])
.\tools\run_spark_tests.ps1                             # Spark parity tests -> data\spark_test_output.txt (UTF-16)
```

## What is implemented (and verified by tests)

| Spec area | Status |
|---|---|
| C1 standardisation: 20 registered transforms, regex/Verhoeff/GSTIN/Luhn validation, DQ flags + score, phonetic & token keys | done |
| C2 multi-key blocking, block-size guard, persisted block index, pair de-dup, pair estimate | done |
| C3 comparators (12) · deterministic / weighted / Fellegi–Sunter (native EM) / hybrid | done (`ml`: falls back to probabilistic – no model bundled; `splink`: accepted in config, native EM runs) |
| C4 anti-match rules (safe AST-evaluated expressions) + steward cannot-link | done |
| C5 clustering: connected components, max size, min edge score, split-at-weakest-edge on conflicting strong IDs | done |
| C6 UCIC: format `UC`+12 digits+Luhn, collision-safe sequence, never reused, MERGE/SPLIT/INACTIVE lineage, old→current resolution | done |
| C7 survivorship: 11 rules incl. custom plugins and `steward_override`, per-attribute lineage | done |
| C8 stewardship: SLA queue, must/cannot-link, bulk actions, overrides, re-cluster | done |
| C9 incremental: hash-based delta, delta-only blocking against the persisted index, only affected golden records rebuilt; SCD-2 xref + golden; full-rebuild impact report | done |
| C10 relationships (`mdm_relationship`) across/within domains, shared UCIC series for non-individuals | done |
| C11 governance: versioned config, maker≠checker, audit log, PII masking (UI + API), role gating | done |
| 11 Streamlit pages, RBAC (`MDM_ADMIN/APPROVER`, `DATA_STEWARD`, `VIEWER`) | done; SSO via proxy headers (see `app/components/common.py`) – only the dev login is tested |

## Measured results (synthetic, 19k records, ~10% duplicates, heavy noise)

Full customer run ≈ 20 s on a laptop. Pairwise **precision 1.00, recall 0.89** at the shipped thresholds; the
remaining misses sit in the steward grey zone (~300 pairs per 5.8k records) or fall below `review_low`. The
spec's recall ≥ 95 % target is *indicative* – tune rules in the Simulator and have stewards label a real gold
set (`tools/label_goldset.py`). These numbers say nothing about real bank data.

## Spark backend (`src/mdm/spark/`, `--engine spark` / `MDM_ENGINE=spark`)

Same config, tables, audit trail and UCIC/lineage behaviour as the pandas engine; the parity tests in `tests/spark`
run both engines on identical bronze data and require identical standardised values, scored pairs, clusters and golden
records, plus incremental, steward-decision and all-seven-domains runs.

| Stage | On Spark | Driver-side |
|---|---|---|
| 1 Standardise | native column expressions for trim/upper/lower/regex/digits/…; one Arrow pandas UDF per attribute for the rest (same Python transforms) | |
| 2 Blocking | block index + hash self-join, size guard, delta-only pair generation against the persisted index | |
| 3 Scoring | `mapInPandas` over joined pairs with the same `Matcher`; Fellegi–Sunter EM fitted on a sampled slice and shipped to executors | |
| 4 Clustering | connected components (min-label propagation, checkpointed) | components with two strong IDs / cannot-link / oversize are re-clustered with the exact pandas algorithm |
| 5 UCIC | | allocation (needs only rid→cluster), SCD-2 merge of xref |
| 6 Survivorship | `applyInPandas` per golden ID | SCD-2 merge of golden (collected) |
| Steward tasks, relationships | | yes |

Verified in **local mode only**, on ~600 records. Scaling to 100M needs a cluster run that has not happened; the
driver-side steps (identity, SCD-2, relationships) and the min-label-propagation CC (large-star/small-star or
GraphFrames would converge faster on long chains) are the first things to revisit. Delta is not wired (Parquet only).
Windows: Spark's Parquet writer needs `winutils.exe`; without `HADOOP_HOME` the backend writes partitions with pyarrow
and lists part files itself. Pin `pandas<3` (PySpark does not support pandas 3).

## Honest gaps vs `project.md`

- **The Spark backend is verified in local mode only (~600 records).** `read_table`/`write_table` for the pandas engine
  still use Parquet and SQLite, Delta is not wired, and the 100M-record / 4-hour SLA is **unvalidated** - no cluster
  run has happened. The pandas engine is comfortable to ~1-2M records per domain.
- No Splink / ML matcher (GraphFrames not used either); oversize blocks are skipped (reported) rather than sub-blocked.
- Sensitive attributes are tokenised only where the config says (`hash_token`, salted SHA-256 by default; plug the
  bank vault/HSM via `set_tokenizer`). PAN is stored in clear in dev tables and masked on display – tokenise it in
  config before real data.
- Databricks job trigger (`app/components/jobs.py`) and `deploy/databricks.yml` are untested skeletons.
- No Unity Catalog/Ranger masking, catalog lineage publish, or DR/runbooks (Phase 5).

## Layout

`config/` YAML + JSON schema + reference data · `src/mdm/` engine (`standardise blocking compare match cluster identity
survivorship incremental steward relationship io api`) · `app/` Streamlit · `jobs/` entrypoints · `tools/` data & gold-set
generators · `tests/` · `deploy/`. Plugin registry: `@register_transform / _comparator / _matcher / _survivorship`.
