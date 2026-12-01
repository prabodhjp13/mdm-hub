# Project: UCIC & Multi-Domain Golden Record Engine (Banking MDM Hub)

## 1. Purpose

Build a **configurable, multi-domain Master Data Management (MDM) engine** for a bank. The engine will:

- Find duplicate and related records across source systems.
- Group them into clusters.
- Create one trusted **golden record** for each real-world entity.

The first domain is **Customer**, where the engine creates the **UCIC (Unique Customer Identification Code)**. This is one permanent identifier for each customer across all products, channels and source systems.

The same engine must also support **Product, Branch, Account, Employee/RM and Counterparty**. A new domain is added **through configuration only, with no code changes**.

| Item | Decision |
|---|---|
| Processing engine | Python 3.11+ / PySpark 3.5+ (runs on Databricks or Cloudera CDP) |
| Storage format | Delta Lake (Iceberg or Parquet as alternatives) |
| Configuration UI | Streamlit |
| Configuration store | Versioned YAML files, mirrored to a Delta config table for audit |
| Target volume | **100 million** source records per domain (Customer), plus incremental daily changes |
| Outputs | Golden records, cross-reference (XREF), match pairs, lineage, data steward review queue |

---

## 2. Business Objectives

1. **One customer, one UCIC.** Every customer gets a single UCIC across CBS, Loans, Cards, CRM, Treasury, Digital and other channels.
2. **Regulatory readiness.** Supports KYC/CKYC, AML/CFT monitoring, CRILC/large-exposure reporting, DICGC single-customer view and RBI data-quality expectations.
3. **Trusted 360° view.** Gives a reliable base for Customer 360, cross-sell, risk aggregation and AI/analytics data products.
4. **Configurable matching and survivorship.** Business and data teams can tune rules, thresholds and source trust levels without IT releases, under maker-checker control.
5. **Explainable and auditable.** Every merge, split and attribute choice can be traced back to a rule, a score and a source record.
6. **Scalable.** Full rebuilds of 100M+ records and daily incremental runs both complete within agreed SLAs.

---

## 3. Key MDM Capabilities

| # | Capability | Description |
|---|---|---|
| C1 | Configurable data standardisation | Validation, cleansing and normalisation rules defined per attribute |
| C2 | Scalable candidate generation | Multi-key blocking, so records are compared only with likely matches |
| C3 | Multiple matching algorithms | Exact (deterministic) rules, fuzzy, phonetic, weighted, probabilistic (Fellegi–Sunter) and an optional ML matcher |
| C4 | Anti-match rules | Rules that block a match outright, e.g. conflicting PANs |
| C5 | Transitive clustering | Graph-based connected components with guards against over-merging |
| C6 | Stable golden ID (UCIC) | A permanent ID that is managed through merges and splits, with lineage |
| C7 | Configurable survivorship | Attribute-level rules that build the golden record |
| C8 | Data stewardship | Manual review queue for uncertain matches, overrides and merge/split actions |
| C9 | Incremental processing | Only new or changed records and affected clusters are reprocessed |
| C10 | Multi-domain and relationships | Customer, Product, Branch, Account and more, with links between domains |
| C11 | Governance | Versioned configuration, maker-checker approval, audit trail, PII protection |

---

## 4. Target Architecture

```
 Sources (CBS, LOS, Cards, CRM, Treasury, Digital, CKYC, HRMS, Branch/Product masters)
        │
        ▼
┌───────────────────┐   ┌───────────────────────────────────────────────┐
│  Bronze (raw)     │   │            Config Store (YAML + Delta)        │
└────────┬──────────┘   │  domains · standardisation · blocking ·       │
         ▼              │  match rules · thresholds · survivorship · IDs│
┌───────────────────┐   └──────────────▲─────────────────┬──────────────┘
│ 1. Profile &      │                  │ edit/approve    │ read
│    Standardise    │◄─────────────────┼─────────────────┘
└────────┬──────────┘          ┌───────┴────────┐
         ▼                     │ Streamlit UI   │
┌───────────────────┐          │ config · test ·│
│ 2. Blocking       │          │ steward · KPIs │
└────────┬──────────┘          └───────▲────────┘
         ▼                             │
┌───────────────────┐                  │
│ 3. Compare &      │──── grey zone ───► Steward queue
│    Score          │                  │
└────────┬──────────┘                  │
         ▼                             │
┌───────────────────┐                  │
│ 4. Clustering     │ connected components + guards
└────────┬──────────┘                  │
         ▼                             │
┌───────────────────┐                  │
│ 5. Golden ID      │ UCIC allocation, merge/split lineage
│    (UCIC)         │                  │
└────────┬──────────┘                  │
         ▼                             │
┌───────────────────┐                  │
│ 6. Survivorship   │──────────────────┘
└────────┬──────────┘
         ▼
 Gold: golden_record · xref · match_pairs · id_lineage · history (SCD-2) · audit
         │
         ▼
 Consumers: CRM, AML/KYC, Customer 360, Regulatory reporting, Risk, AI data products
```

---

## 5. Domain Model

Each domain is described by a **domain config**. The engine itself contains no domain-specific logic.

| Domain | Strong identifiers | Fuzzy / supporting attributes | Typical sources | Notes |
|---|---|---|---|---|
| **Customer – Individual** | PAN, Aadhaar reference/token, CKYC no., Passport, Voter ID, Driving Licence, mobile, email | Name, DOB, gender, address, father's/spouse name | CBS, LOS, Cards, CRM, Digital, CKYC | Generates the **UCIC** |
| **Customer – Non-Individual** | PAN, CIN/LLPIN, GSTIN, LEI, TAN, Udyam no. | Legal/trade name, registered address, date of incorporation | CBS, Corporate LOS, Trade Finance | Shares the UCIC series, or uses a separate series (configurable) |
| **Product** | Product code, scheme code, GL code | Product name, description | CBS, Cards, Loans, Treasury | Hierarchy: Line of business → Category → Product → Variant |
| **Branch** | IFSC, SOL ID, MICR, BSR code | Branch name, address, geo-coordinates | CBS, HRMS, RBI IFSC master | Hierarchy: Zone → Region → Branch; branch merges and closures are tracked |
| **Account** | Account no. + source system | — | CBS, Cards, Loans | Linked to UCIC, Product and Branch |
| **Employee / RM** | Employee ID, official email | Name | HRMS, CRM | Mapping of customers to relationship managers |
| **Counterparty / Beneficiary** | Account no. + IFSC, VPA, LEI | Beneficiary name | Payments, Trade | Used for AML and fraud analytics |

**Cross-domain relationships** are stored in `mdm_relationship`:

- Customer ↔ Account: primary holder, joint holder, nominee, guarantor, POA.
- Account ↔ Product.
- Account ↔ Branch.
- Customer ↔ Customer: household, corporate group, UBO, director, authorised signatory.
- Customer ↔ Employee/RM.

---

## 6. Processing Pipeline (PySpark)

### 6.1 Stage 1 – Profiling & Standardisation

All transforms are registered Python functions. Each attribute's config references them by name.

| Transform | Purpose / example |
|---|---|
| `trim`, `upper`, `strip_control_chars`, `collapse_spaces` | Basic cleansing |
| `regex_validate` | Format checks; an invalid value becomes **NULL** and a DQ flag is set |
| `checksum_validate` | Check-digit validation where applicable (e.g. Aadhaar Verhoeff, GSTIN) |
| `name_normalise` | Removes salutations (MR, MRS, SHRI, SMT, DR, M/S), expands initials, removes S/O, D/O, W/O |
| `phone_normalise` | Strips `+91`/`0` and keeps the last 10 digits; rejects dummy numbers (`9999999999`, `0000000000`) |
| `email_normalise` | Converts to lower case; rejects junk or placeholder domains |
| `address_parse` | Splits into house, street, locality, city, district, state and PIN; validates against the pincode master |
| `date_normalise` | Handles multiple date formats; rejects placeholder dates (e.g. `1900-01-01`) |
| `phonetic` | Double Metaphone, or Soundex tuned for Indian names |
| `token_sort` / `tokenise` | Prepares names and addresses for token-based similarity |
| `lookup_map` | Synonym tables for city, state, product and legal suffixes (PVT LTD / PRIVATE LIMITED) |
| `hash_token` | Tokenises sensitive IDs (Aadhaar, PAN) through the bank's vault/HSM |

Default validation patterns, all editable in config:

| Attribute | Default rule |
|---|---|
| PAN | `^[A-Z]{5}[0-9]{4}[A-Z]$` |
| Aadhaar reference | 12 characters plus a Verhoeff check (stored only as a token or reference) |
| Passport | `^[A-Z][0-9]{7}$` |
| Voter ID | `^[A-Z]{3}[0-9]{7}$` |
| Driving Licence | `^[A-Z]{2}[0-9]{2}[0-9]{4}[0-9]{7}$` (hyphens and spaces removed first) |
| Mobile | 10 digits starting 6–9 |
| GSTIN | `^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]$` |
| CIN | 21-character CIN pattern |

**Output:** `std_<domain>`, containing:

- The original columns.
- Standardised columns (`*_std`).
- Derived keys (`*_phon`, `*_tok`).
- `dq_flags` (an array) and a `dq_score`.

### 6.2 Stage 2 – Blocking (essential at 100M scale)

Comparing every record with every other record would mean about 5×10¹⁵ pairs for 100M records, which is not feasible. **Blocking** compares only records that share at least one blocking key.

- Several blocking keys are applied with **OR** semantics, and the resulting candidate pairs are de-duplicated.
- Example Customer blocking keys:
  - `pan`
  - `aadhaar_token`
  - `ckyc_no`
  - `mobile`
  - `email`
  - `passport`
  - `dob + first3(name_phon)`
  - `pin + name_phon`
- **Block-size guard:** blocks larger than `max_block_size` (default 1,000) are sub-blocked or skipped and reported. This stops shared numbers (agent mobiles, branch landlines) from creating huge blocks.
- Pairs are generated with a self-join on `block_key`, keeping only `id_a < id_b`. Skewed keys are salted.
- **Target:** about 2–5 billion candidate pairs for 100M records. The UI shows an estimate before each run.

### 6.3 Stage 3 – Comparison & Scoring

**Comparator library**

| Comparator | Typical use |
|---|---|
| `exact` | IDs, IFSC, product codes |
| `exact_null_safe` | Two NULL values never count as a match |
| `jaro_winkler` | Person names |
| `levenshtein` / `damerau_levenshtein` (normalised) | IDs with typing errors, account numbers |
| `token_set_ratio` / `token_sort_ratio` | Reordered names, addresses |
| `phonetic_eq` | Names that sound alike |
| `jaccard_ngram` (q = 2/3) | Addresses, product descriptions |
| `date_tolerance` | DOB, including ± days and day/month swaps |
| `numeric_tolerance` | Amounts, rates |
| `geo_distance_km` | Branch and ATM locations |
| `initials_match` | "R K SHARMA" vs "RAJESH KUMAR SHARMA" |
| `cosine_embedding` *(optional)* | Semantic similarity for names and descriptions |

**Matching methods** (selectable for each domain, and can be combined as `hybrid`):

1. **Deterministic rules.** An ordered list of conditions, where the first rule that hits wins. Each rule has a fixed confidence. Example: `PAN exact AND name JW ≥ 0.90 → 0.97`.
2. **Weighted scoring.** Score = Σ(weight × similarity) / Σ weights, then compared with the thresholds.
3. **Probabilistic (Fellegi–Sunter).** m/u probabilities are estimated with EM, either natively or with **Splink** on Spark. The output is a match weight and a match probability.
4. **ML classifier** *(optional)*. A gradient-boosted model trained on data steward decisions.

**Anti-match (veto) rules**, which override every positive rule:

- Both records have valid PANs and the PANs differ.
- DOB differs by more than N years and is not a day/month swap.
- Gender mismatch (configurable).
- Different CIN/GSTIN for non-individual customers.
- The pair is on the steward "cannot-link" list.

**Decision bands**

| Score | Action |
|---|---|
| ≥ `auto_match` (e.g. 0.92) | Merge automatically |
| between `review_low` and `auto_match` | Send to the data steward queue |
| < `review_low` | No match |

Each scored pair stores `rule_id`, `method`, the similarity for each attribute and a JSON `explanation`.

### 6.4 Stage 4 – Clustering

- A graph is built in which:
  - Vertices are source records.
  - Edges are auto-matched pairs plus steward "must-link" decisions.
  - Steward "cannot-link" pairs are removed.
- **Connected components** then provide full transitive closure. For example, if A matches B on PAN and B matches C on mobile, A, B and C end up in one cluster.
  - Implemented with GraphFrames `connectedComponents()` with checkpointing, **or** an iterative large-star/small-star union-find in pure PySpark.
- **Over-merge guards:**
  - `max_cluster_size` (e.g. 50): larger clusters are flagged for steward review.
  - Edges below `min_edge_score` are pruned.
  - If a cluster contains two different valid strong IDs (e.g. two PANs), it is split at the weakest edge.

### 6.5 Stage 5 – UCIC / Golden ID Allocation

- **Format** is configurable, e.g. `UC` + a 12-digit sequence + a Luhn check digit. The ID carries **no business meaning** and does not depend on which rule produced the match.
- IDs come from a central, collision-safe sequence and are **never reused**.
- **Persistence across runs:**

| Scenario | Outcome |
|---|---|
| New cluster | A new UCIC is issued |
| Cluster maps to exactly one existing UCIC | That UCIC is retained |
| **Merge** (cluster maps to several existing UCICs) | The surviving UCIC is chosen by rule (oldest / largest cluster / highest-priority source). Retired UCICs are logged in `golden_id_lineage` with action `MERGE` and keep pointing to the survivor |
| **Split** | The largest part keeps the UCIC; the other parts get new UCICs (`SPLIT`) |
| All source records closed | UCIC marked `INACTIVE`, not deleted |

- Downstream systems can resolve any old UCIC to its current UCIC through the lineage table or an API.

### 6.6 Stage 6 – Survivorship (Golden Record Construction)

Survivorship is configured **per attribute** as a chain of rules. The rules are evaluated in order until one of them settles the value.

| Rule | Description |
|---|---|
| `source_priority` | Ordered trust list, e.g. CKYC > CBS > LOS > CRM > Digital |
| `most_recent` | Value with the latest `last_updated_ts` |
| `most_frequent` | Value appearing in the most member records |
| `most_complete` | Longest or most fully populated value (useful for addresses) |
| `highest_quality` | Best DQ score, or a verified flag (e.g. `kyc_verified = Y`) |
| `oldest` | Earliest value (e.g. customer-since date) |
| `min` / `max` | Numeric or date values |
| `aggregate_list` | Keeps all distinct values, ranked (e.g. all mobiles and emails) |
| `custom` | A Python function registered as a plugin |
| `steward_override` | A value pinned manually by a steward; always wins |

- An optional **record-level** "best record" score is available as a fallback.
- Each golden attribute stores `src_system`, `src_record_id` and `rule_applied`, so its lineage is fully traceable.
- Implementation:
  - Simple rules use native Spark functions (`max_by`, `min_by`, window functions).
  - Custom rules use `applyInPandas` per cluster.

### 6.7 Incremental Processing

- New or changed records are detected from source CDC or by comparing hashes.
- The delta is standardised and blocked **against the persisted block index** of the full standardised master.
- Only **affected clusters** are re-clustered and re-survived. These are the clusters touched by delta records, plus their neighbours.
- A full rebuild can be run on demand (e.g. after a rule change). It produces an **impact report** comparing before and after: merges, splits and changed attributes.
- Golden records and XREF are kept as **SCD-2**, giving a full history.

---

## 7. Configuration Model

Configuration is held as **versioned YAML**, one file per domain. It is mirrored to `mdm_config` (Delta) with these fields:

- `version`
- `status`: DRAFT → SUBMITTED → APPROVED → ACTIVE → RETIRED
- `maker`, `checker`, `timestamps`

Pipelines run only on the **ACTIVE** version, and every run records the config version it used.

```yaml
# config/domains/customer_individual.yaml
domain: customer_individual
entity_key: src_record_id
source_systems:
  - {name: CKYC,    table: bronze.ckyc_customer,  priority: 1, id_col: CKYC_NO}
  - {name: CBS,     table: bronze.cbs_customer,   priority: 2, id_col: CUST_ID}
  - {name: LOS,     table: bronze.los_applicant,  priority: 3, id_col: APPLICANT_ID}
  - {name: CARDS,   table: bronze.cards_customer, priority: 4, id_col: CARD_CUST_ID}
  - {name: DIGITAL, table: bronze.digital_user,   priority: 5, id_col: USER_ID}

attributes:
  - name: pan
    source_cols: {CBS: PAN_NO, LOS: PAN, CKYC: PAN}
    standardise: [trim, upper, {regex_validate: '^[A-Z]{5}[0-9]{4}[A-Z]$'}]
    sensitive: true
  - name: aadhaar_token
    source_cols: {CBS: AADHAAR_REF, CKYC: AADHAAR_REF}
    standardise: [trim, strip_control_chars, hash_token]
    sensitive: true
  - name: mobile
    standardise: [phone_normalise]
  - name: email
    standardise: [email_normalise]
  - name: full_name
    derive: "concat_ws(' ', FIRST_NAME, MIDDLE_NAME, LAST_NAME)"
    standardise: [upper, name_normalise]
    derived_keys: [phonetic, token_sort]
  - name: dob
    standardise: [date_normalise]
  - name: address
    standardise: [address_parse]
  - name: pin

blocking:
  max_block_size: 1000
  keys:
    - [pan]
    - [aadhaar_token]
    - [ckyc_no]
    - [mobile]
    - [email]
    - [dob, full_name_phon_first3]
    - [pin, full_name_phon]

matching:
  method: hybrid            # deterministic | weighted | probabilistic | ml | hybrid
  deterministic_rules:      # ordered; first hit wins
    - id: D01_CKYC
      confidence: 1.00
      all: [{attr: ckyc_no, cmp: exact}]
    - id: D02_PAN_NAME_DOB
      confidence: 0.99
      all: [{attr: pan, cmp: exact},
            {attr: full_name, cmp: jaro_winkler, min: 0.85},
            {attr: dob, cmp: exact}]
    - id: D03_AADHAAR_NAME
      confidence: 0.97
      all: [{attr: aadhaar_token, cmp: exact},
            {attr: full_name, cmp: token_set_ratio, min: 0.85}]
    - id: D04_MOBILE_NAME_DOB
      confidence: 0.93
      all: [{attr: mobile, cmp: exact_null_safe},
            {attr: full_name, cmp: jaro_winkler, min: 0.92},
            {attr: dob, cmp: date_tolerance, params: {allow_dm_swap: true}}]
  weighted:
    comparisons:
      - {attr: full_name, cmp: jaro_winkler, weight: 0.30}
      - {attr: dob,       cmp: date_tolerance, params: {days: 0, allow_dm_swap: true}, weight: 0.25}
      - {attr: mobile,    cmp: exact_null_safe, weight: 0.20}
      - {attr: pin,       cmp: exact_null_safe, weight: 0.10}
      - {attr: address,   cmp: token_set_ratio, weight: 0.15}
  probabilistic:
    engine: splink
    em_training_blocks: [[dob], [pin]]
  anti_rules:
    - {id: X01_PAN_CONFLICT, when: "a.pan IS NOT NULL AND b.pan IS NOT NULL AND a.pan <> b.pan"}
    - {id: X02_DOB_GAP,      when: "abs(year(a.dob) - year(b.dob)) > 2"}
  thresholds: {auto_match: 0.92, review_low: 0.75}

clustering:
  algorithm: connected_components
  max_cluster_size: 50
  min_edge_score: 0.80

golden_id:
  name: UCIC
  prefix: UC
  length: 12
  check_digit: luhn
  merge_survivor: oldest    # oldest | largest_cluster | source_priority

survivorship:
  default: [source_priority, most_recent]
  attributes:
    full_name:   [{highest_quality: kyc_verified}, source_priority, most_complete]
    dob:         [{highest_quality: kyc_verified}, most_frequent]
    mobile:      [most_recent, most_frequent]
    email:       [most_recent]
    address:     [source_priority, most_complete]
    all_mobiles: [aggregate_list]
```

Matching configs are also provided for `customer_non_individual`, `product`, `branch`, `account`, `employee` and `counterparty`. Every file is validated against `config/schema/domain.schema.json`.

---

## 8. Streamlit Configuration & Stewardship App

| # | Page | Functionality |
|---|---|---|
| 1 | **Domains & Sources** | Create domains, register source tables, map columns to attributes, set source priority |
| 2 | **Standardisation** | Choose transforms for each attribute, with a live before/after preview and a regex tester |
| 3 | **Data Profiling** | Null %, distinct %, invalid %, top values and pattern frequency, per source |
| 4 | **Blocking** | Define blocking keys, then see the estimated pair count, block-size histogram and skew warnings |
| 5 | **Match Rules** | Deterministic rule builder (with drag-to-reorder), weighted sliders, probabilistic settings, anti-rules, thresholds |
| 6 | **Rule Simulator** | Runs on a 1–5% sample and shows the match rate, cluster-size distribution, sample pairs with explanations, and a comparison with the ACTIVE config |
| 7 | **Survivorship** | Build the rule chain for each attribute and preview the golden record for a chosen cluster |
| 8 | **Versioning & Approval** | Compare versions side by side, submit, approve or reject (maker-checker), activate and roll back |
| 9 | **Steward Queue** | Review grey-zone pairs and oversized clusters side by side; decide match / not-match, merge / split, or override an attribute; supports bulk actions and SLA tracking |
| 10 | **UCIC / Golden Record Search** | Search by UCIC, PAN, mobile or name; view members, lineage, history and relationships |
| 11 | **Run Monitor & KPIs** | Run status, stage timings, volumes, duplicate %, match rate, steward backlog, DQ trends |

**UI principles**

- Streamlit **does not run heavy jobs** itself. It triggers them through the Databricks Jobs API or a spark-submit wrapper, then polls for status.
- Previews run on samples of **100k rows or fewer**, using Spark Connect or Databricks SQL.
- Four roles are supported: `MDM_ADMIN`, `MDM_APPROVER`, `DATA_STEWARD` and `VIEWER`. Users sign in with SSO (Entra ID / LDAP).
- PII is **masked by default**, and only users whose role allows it can unmask.

---

## 9. Data Model (Gold Layer – Delta)

| Table | Key | Purpose |
|---|---|---|
| `std_<domain>` | `src_system, src_record_id` | Standardised source records with DQ flags |
| `block_index_<domain>` | `block_key_hash, src_record_id` | Persisted blocking index used by incremental runs |
| `match_pair_<domain>` | `id_a, id_b, run_id` | Score, rule, method, attribute similarities, explanation, decision |
| `cluster_<domain>` | `src_record_id` | Golden ID, cluster size, run ID |
| `xref_<domain>` | `src_system, src_record_id` | Source-to-UCIC/golden-ID mapping (SCD-2) |
| `golden_<domain>` | `golden_id` | Survived attributes plus lineage for each attribute (SCD-2) |
| `golden_id_lineage` | `old_id, new_id` | MERGE / SPLIT / RETIRE events |
| `steward_task` | `task_id` | Review tasks, assignee, status, decision, comments |
| `steward_decision` | `id_a, id_b` | Persistent must-link / cannot-link decisions |
| `mdm_relationship` | `from_gid, to_gid, rel_type` | Links within and across domains |
| `mdm_config` | `domain, version` | Configuration versions and approval audit |
| `mdm_run_audit` | `run_id, stage` | Counts, timings, config version, status |

**Physical design**

- `std` and `block_index` are bucketed or Z-ordered on `block_key_hash`.
- Golden tables are Z-ordered on `golden_id`.

**Serving**

- A REST API returns UCIC and golden-record lookups for operational systems.
- Golden tables are published to the catalog for analytics.

---

## 10. Scale & Performance Design (100M Records)

| Area | Approach |
|---|---|
| Blocking | Multi-key blocking, block-size cap, salting for skewed keys, pair de-duplication |
| Joins | Hash-partitioned self-joins; AQE and skew-join enabled |
| Comparators | Native Spark functions first; vectorised Pandas UDFs (`rapidfuzz`) where needed; no row-level Python UDFs in hot paths |
| Clustering | Connected components with periodic checkpoints |
| Survivorship | `max_by` / `min_by` / window functions; `applyInPandas` only for custom rules |
| Incremental | Delta records are blocked against the persisted index; only affected clusters are recomputed |
| Storage | Delta `OPTIMIZE` + `ZORDER`; Photon where available |
| Indicative sizing (to be validated in POC) | Full run: 20–40 workers × 16 cores / 64–128 GB; daily delta: 4–8 workers |
| Indicative SLA | Full rebuild of 100M ≤ 4 hrs; daily delta (≤ 1M changes) ≤ 45 min |

A synthetic data generator (`tools/synth_data.py`) produces 100M realistic Indian banking records for performance and accuracy testing. Duplicate rates are controlled (8–12%), and the generator adds realistic noise:

- Name variants, typos and initials.
- Day/month swaps in DOB.
- Missing IDs.
- Shared mobile numbers.
- Address variations.

---

## 11. Quality, Security & Governance

- **Accuracy KPIs:** precision, recall and F1, measured against a labelled gold set of 5,000 or more pairs per domain. Indicative target for Customer: precision ≥ 98%, recall ≥ 95%.
- **Operational KPIs:**
  - Duplicate rate.
  - UCIC coverage (% of source records mapped).
  - Steward backlog and SLA.
  - Merge/split volumes.
  - DQ score trend.
- **PII protection:**
  - Aadhaar is stored only as a token or reference, in line with UIDAI norms.
  - PAN and other IDs are tokenised or encrypted through the bank's vault/HSM.
  - Column masking and row-level security are enforced in Unity Catalog or Ranger.
- **Audit:** every configuration change, steward decision and pipeline run is logged with the user, timestamp and config version.
- **Explainability:** any golden record can be traced from UCIC → cluster → pair → rule → attribute similarity → source record.
- **Lineage and catalog:** golden tables are registered in Unity Catalog / Atlas, and lineage is published to the enterprise data catalog.

---

## 12. Repository Structure

```
mdm-hub/
├── project.md
├── README.md
├── pyproject.toml
├── config/
│   ├── schema/domain.schema.json
│   ├── domains/{customer_individual,customer_non_individual,product,branch,account,employee,counterparty}.yaml
│   └── reference/{pincode_master.csv,salutations.txt,city_synonyms.csv,legal_suffixes.csv}
├── src/mdm/
│   ├── core/            # config loader, schema validation, run context, logging, audit
│   ├── standardise/     # transforms + registry
│   ├── blocking/        # key generation, pair generation, skew handling
│   ├── compare/         # comparators (native + pandas UDF)
│   ├── match/           # deterministic, weighted, fellegi_sunter, ml, anti_rules
│   ├── cluster/         # connected components, guards, split logic
│   ├── identity/        # UCIC / golden ID allocation, merge/split lineage
│   ├── survivorship/    # rule engine + built-in rules
│   ├── incremental/     # change detection, affected-cluster logic
│   ├── steward/         # task generation, decision application
│   ├── relationship/    # cross-domain links
│   ├── io/              # Delta readers/writers, SCD-2 utilities
│   ├── api/             # UCIC lookup service (FastAPI)
│   └── pipeline.py      # orchestrates stages 1–6 per domain
├── jobs/
│   ├── run_full.py          # --domain --config-version
│   ├── run_incremental.py
│   └── run_simulation.py
├── app/                     # Streamlit
│   ├── Home.py
│   ├── pages/01_Domains.py … 11_Run_Monitor.py
│   └── components/          # shared widgets, masking, auth
├── tools/
│   ├── synth_data.py
│   └── label_goldset.py
├── tests/
│   ├── unit/            # transforms, comparators, survivorship rules
│   ├── integration/     # end-to-end on small fixtures
│   └── fixtures/
└── deploy/              # Databricks asset bundle / job JSON, CI/CD
```

---

## 13. Engineering Conventions

1. **No domain-specific logic in code.** All behaviour is driven by config. New behaviour is added as a registered plugin.
2. **Plugin registry:** `@register_transform`, `@register_comparator`, `@register_matcher` and `@register_survivorship`. Config refers to plugins by name.
3. **Prefer native Spark expressions.** Use Pandas UDFs (Arrow) only when needed.
4. **Idempotent stages.** Every stage is keyed by `run_id` and can be restarted.
5. **NULL never matches NULL.** Invalid values become NULL; surrogate values are never used.
6. **Code quality:** type hints, `ruff` + `black`, and `pytest` + `chispa`. Coverage must be at least 80% on `src/mdm`.
7. **Logging:** structured JSON logs (domain, run_id, stage, counts, duration). Raw PII is never logged.

---

## 14. Delivery Phases

| Phase | Scope | Exit criteria |
|---|---|---|
| **0 – Foundation** (2 wks) | Repo, config schema, synthetic 100M data, Delta layout, CI/CD | Schema validation and synthetic data available |
| **1 – Customer UCIC core** (4 wks) | Standardisation, blocking, deterministic + weighted matching, anti-rules, connected components, UCIC allocation, core survivorship | UCIC generated end-to-end on 100M synthetic records |
| **2 – Advanced matching & stewardship** (4 wks) | Probabilistic (Fellegi–Sunter), fuzzy/phonetic tuning, steward queue, full survivorship library, incremental runs, merge/split lineage | Precision/recall targets met; incremental SLA met |
| **3 – Streamlit app** (3 wks, overlaps Phase 2) | All 11 pages, maker-checker, simulator, RBAC, masking | UAT sign-off by data stewards |
| **4 – Multi-domain** (4 wks) | Non-Individual customers, Product, Branch, Account, Employee, Counterparty; relationship model; UCIC lookup API | Golden records for all domains; relationships populated |
| **5 – Hardening** (2 wks) | Performance tuning, monitoring, DR, runbooks, optional ML matcher | Production readiness sign-off |

---

## 15. Assumptions & Open Points

- The target platform (Databricks or Cloudera CDP) needs to be confirmed. The `io/` and job-trigger layers keep both options open.
- The list of source systems, source priority and KYC-verified indicators for each domain must be confirmed with data owners.
- Business decisions are needed on:
  - Shared mobiles and emails (family or corporate).
  - Joint-account holders.
  - Minors and guardians.
  - Whether Non-Individual customers share the UCIC series.
- The approach to Aadhaar and PAN tokenisation depends on the bank's vault/HSM and its integration pattern.
- Data steward capacity is needed to label the gold set before Phase 2.
- All sizing, SLA, accuracy and timeline figures are indicative and must be validated in a POC.
