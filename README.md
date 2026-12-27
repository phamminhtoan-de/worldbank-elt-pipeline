# World Bank Global Development ELT & Data Warehouse

> A global macroeconomic and development data warehouse built from the World Bank Open Data API v2 using a Medallion ELT architecture for multi-dimensional analysis by country, region, and income group.

[![CI](https://github.com/phamminhtoan-de/worldbank-elt-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/phamminhtoan-de/worldbank-elt-pipeline/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.12+-3776AB.svg?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-3.4.0-017CEE.svg?style=flat&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-4169E1.svg?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-1.12.7-FF694B.svg?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Parquet](https://img.shields.io/badge/Apache_Arrow-Parquet-3178C6.svg?style=flat&logo=apache&logoColor=white)](https://arrow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)

---

## 1. Overview

**World Bank Global Development ELT** is an end-to-end data engineering platform that ingests global macroeconomic and development indicators from the **World Bank Open Data API (v2)** into **PostgreSQL**, transforms data with **dbt** across a **Medallion architecture (Bronze → Silver → Gold + Error Quarantine)**, and orchestrates the full workflow with **Apache Airflow 3.4.0** on Docker.

### What Problem Does This Solve?
- **Fragile high-volume paginated APIs:** World Bank endpoints return thousands of paginated country-year pages across hundreds of indicators, making runs prone to timeouts, rate limits, and mid-run failures.
- **Analytical pitfalls in raw data:** Raw payloads mix **217 sovereign countries** with **79 aggregate entities** (`World`, geographic regions, income groups), combine additive metrics with non-additive ones (`%`, ratios, per-capita values), and omit `country_iso3` on several income-group codes (`XD`, `XM`, `XN`, `XT`, `XY`).
- **Lack of recovery and quality observability:** Ad-hoc scripts risk loading duplicates on retry and fail to retain audit trails explaining why bad rows were dropped.

### Why It Matters
The platform establishes a resilient, idempotent, and fully observable Data Warehouse so BI engineers and Data Analysts can query curated Star Schema tables and Analytical Marts directly without double counting or re-parsing raw JSON.

### Objectives
- Build an automated, fault-tolerant **ELT pipeline** with checkpointing, `auto-resume`, and incremental lookback windows.
- Extract country metadata, indicator metadata, and 500+ indicator time series from World Bank REST API v2 into integrity-checked **Parquet** files.
- Load raw data into PostgreSQL (`bronze`) atomically via `COPY`, preventing duplicate loads by `batch_id` while preserving raw payloads in `raw_payload` (`JSONB`).
- Transform data across **17 dbt models** from Silver cleaning into Gold Star Schema and Analytical Marts.
- Enforce **Data Quality** with **102 automated dbt tests** and a centralized error quarantine table (`error.dq_error_logs`).
- Orchestrate 3 Bronze ingestion modes and execute all 17 dbt models individually via **Apache Airflow 3.4.0** (`LocalExecutor`) on Docker.

---

## 2. Architecture

The pipeline implements a **Medallion ELT architecture** orchestrated centrally by Apache Airflow 3.4.0:

```text
World Bank API v2 ──► Extract (Python Streaming) ──► Raw Parquet Staging ──► Load (PostgreSQL COPY)
                                                                                    │
                                                                                    ▼
BI / Analytics & dbt Docs ◄── Gold Marts & Star Schema ◄── Silver Layer ◄── Bronze Layer (+ elt_metadata)
                                        │
                                        ▼
                       Error Quarantine (error.dq_error_logs) & 102 dbt tests
```

```mermaid
flowchart LR
    API["World Bank API v2\n(Countries, Metadata, Indicators)"] --> EXT["Python Streaming Extract\n+ Checkpoints (elt_metadata)"]
    EXT --> PQ["Local Raw Parquet\n(data/*.parquet)"]
    PQ --> BRONZE["PostgreSQL: bronze\n(raw_worldbank_*)"]

    subgraph DBT["dbt Core Transformations (17 tables)"]
        BRONZE --> SILVER["silver\n3 Staging + 2 Intermediate"]
        SILVER --> GOLD_CORE["gold (Star Schema)\n4 Dim + 1 Bridge + 1 Fact"]
        GOLD_CORE --> CHECK["Check Silver and fact values"] --> GOLD_MART["3 value marts"]
        SILVER --> COVERAGE["2 coverage marts"]
        BRONZE -.-> ERR["error.dq_error_logs\nQuarantine & Test Alerts"]
        SILVER -.-> ERR
        GOLD_CORE -.-> ERR
    end

    GOLD_MART --> BI["BI Dashboards / SQL Analytics"]
    COVERAGE --> BI
    DBT --> DOCS["dbt Docs Catalog & Lineage"]

    AF["Apache Airflow 3.4.0\n26 Tasks / 4 Medallion TaskGroups"] -. Orchestrates .-> EXT
    AF -. Orchestrates .-> BRONZE
    AF -. Orchestrates .-> DBT
```

---

## 3. Tech Stack

| Component | Technology / Version | Role |
|-----------|----------------------|------|
| **Python** | 3.12+ | Streaming API extraction, Parquet I/O, PostgreSQL `COPY` loading, checkpointing, and failure recovery |
| **PostgreSQL** | 18 (DWH) / 16 (Airflow DB) | Target Data Warehouse (`WorldBank_DWH`) and Airflow metadata database |
| **dbt Core** | `dbt-core 1.12.7`, `dbt-postgres 1.11.0`, `dbt-utils 1.4.1` | SQL transforms for Silver/Gold/Error, incremental `merge`, 102 DQ tests, and Data Catalog generation |
| **Apache Airflow** | `3.4.0` (`LocalExecutor`, Task SDK) | Workflow orchestration, Bronze mode branching (API / Parquet / Skip), per-model retries, and task logging |
| **Apache Arrow / Pandas** | `pyarrow >= 26.0`, `pandas >= 3.0` | Columnar Raw Parquet storage with strict typing and chunked processing |
| **psycopg** | `psycopg[binary] >= 3.3` | High-throughput PostgreSQL `COPY` loading and transactional state management |
| **Docker & Compose** | Multi-service stack | Packages and runs Airflow 3 (`apiserver`, `scheduler`, `dag-processor`, `triggerer`, `postgres`) |
| **Git** | Feature-branch workflow | Version control with focused commits scoped by component |

---

## 4. Data Sources

All data is ingested from the **World Bank Open Data API v2** (`source_id = 2` — *World Development Indicators*):

| Dataset | API Endpoint | Raw Storage Format | Target Bronze Table |
|---------|--------------|--------------------|---------------------|
| **Countries & Aggregates** | `/v2/country` | Parquet (`raw_worldbank_countries.parquet`) | `bronze.raw_worldbank_countries` |
| **Indicator Metadata & Topics** | `/v2/source/{id}/indicator` | Parquet (`raw_worldbank_indicator_metadata.parquet`) | `bronze.raw_worldbank_indicator_metadata` |
| **Indicator Time Series** | `/v2/country/all/indicator/{code}` | Per-indicator Parquet (`raw_worldbank_indicators__<code>.parquet`) | `bronze.raw_worldbank_indicators` |

Every Bronze table preserves the original JSON record in `raw_payload` (`JSONB`) alongside lineage metadata columns (`extracted_at`, `batch_id`, `source_endpoint`, `ingestion_run_id`, `ingested_at`).

---

## 5. Project Structure

```text
worldbank-elt-pipeline/
│
├── .github/workflows/ci.yml
├── ci/                                # Disposable PostgreSQL regression fixtures
├── tests/                             # Offline planner and checkpoint tests
├── airflow/
│   ├── dags/
│   │   └── worldbank_elt_pipeline.py       # Unified DAG with 3 Bronze modes (26 tasks, 4 Medallion TaskGroups)
│   └── Dockerfile                          # Airflow 3.4.0 image with isolated /opt/venvs/pipeline virtualenv
│
├── dbt_transform/
│   ├── macros/
│   │   ├── generate_schema_name.sql        # Direct schema routing (silver, gold, error)
│   │   └── log_dbt_test_errors.sql         # on-run-end hook logging dbt test warnings/failures
│   ├── models/
│   │   ├── staging/                        # 3 Silver Staging models + source.yml + tests
│   │   ├── intermediate/                   # 2 Silver Intermediate models (topics & completeness)
│   │   ├── marts/
│   │   │   ├── core/                       # 6 Gold Star Schema models (Dims, Bridge, Fact)
│   │   │   └── analytics/                  # 5 Gold Analytical Marts (Macro & Coverage)
│   │   └── errors/                         # Centralized error.dq_error_logs model + tests
│   ├── tests/                              # Singular SQL data quality tests
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── profiles.yml
│
├── src/
│   ├── config/
│   │   ├── logger.py                       # Centralized structured logging to logs/pipeline.log
│   │   ├── pipeline.yml                    # Default load_mode, chunk_size, incremental, and backfill config
│   │   └── settings.py                     # Merged configuration loader (.env + pipeline.yml)
│   ├── extract/
│   │   ├── api_client.py                   # HTTP client with retry and rate-limit backoff
│   │   ├── extractor.py                    # Paginated streaming extractor for World Bank API
│   │   └── parser.py                       # JSON flattener and Arrow/Parquet schema normalizer
│   ├── load/
│   │   ├── loader.py                       # Atomic PostgreSQL COPY loader (append/upsert/replace)
│   │   ├── serializer.py                   # CSV/JSONB serializer for COPY streams
│   │   └── sql_ops.py                      # DDL generator and staging-to-Bronze merge SQL
│   ├── pipeline/
│   │   ├── extract_stage.py                # Stage 1: API -> Parquet with per-task checkpointing
│   │   ├── load_stage.py                   # Stage 2: Parquet -> Bronze with DB reconnect logic
│   │   ├── load_only.py                    # Offline --load-only mode (ingests existing Parquet, skips API)
│   │   └── runner.py                       # Ingestion orchestrator and incremental planner
│   ├── reliability/
│   │   ├── checkpoints.py                  # Per-indicator extract/load state persistence
│   │   ├── incremental.py                  # Incremental planner using API lastupdated & lookback_years
│   │   ├── recovery.py                     # Corrupt Parquet recovery & Windows <-> Linux path mapping
│   │   ├── runs.py                         # Lifecycle manager for ingestion_run_id
│   │   ├── schema.py                       # elt_metadata schema and state table initializer
│   │   └── watermarks.py                   # High-watermark lookup utilities
│   └── storage/
│       ├── database.py                     # PostgreSQL connection manager & raw_payload JSONB backfill
│       └── parquet_io.py                   # Atomic .parquet.tmp writer & Parquet integrity checks
│
├── data/                                   # Local Raw Parquet directory (gitignored)
├── logs/                                   # Centralized pipeline.log & dbt.log (gitignored)
├── docker-compose.yml                      # Airflow 3.4.0 stack with Docker log rotation
├── main.py                                 # Python CLI entrypoint
├── requirements.txt
├── .env.example
├── .dockerignore
├── .gitignore
└── README.md
```

---

## 6. Data Pipeline & Workflow

The project follows an **ELT** pattern (**Extract → Load Bronze → Transform inside PostgreSQL with dbt**) orchestrated by Apache Airflow 3.4.0.

### 6.1. Extract
- Auto-discovers indicators from World Bank Source `2` (capped by `--max-indicators`, default `500`) and checks the API `lastupdated` timestamp.
- Plans **incremental** refreshes using `elt_metadata` watermarks and a `lookback_years: 3` window, skipping unchanged indicators and fetching only new or updated years.
- Streams paginated responses in chunks (`chunk_size: 5000`), writes to temporary `.parquet.tmp` files, validates integrity (row count, schema, `batch_id`), and atomically renames to `data/*.parquet`.
- Persists per-indicator checkpoints in `elt_metadata.ingestion_checkpoints`, enabling `auto-resume` after interruptions and automatic **cross-platform Windows ↔ Linux path mapping** between host runs and Docker containers.

### 6.2. Transform
- Runs directly inside PostgreSQL via **dbt Core** across **17 SQL models**:
  - **Silver (`silver`):** Deduplicates Bronze records by latest `(ingested_at DESC, extracted_at DESC)`, casts coordinates and valid years (`1960–2100`), recovers missing `country_iso3` values via `country_iso2` mapping (`XD/XM/XN/XT/XY` → `HIC/LIC/LMC/UMC/INX`), explodes multi-topic arrays (`int_indicator_topics`), and computes data completeness (`int_indicator_completeness`).
  - **Gold Core (`gold`):** Builds a **Kimball Star Schema** (`dim_country`, `dim_indicator`, `dim_year`, `dim_topic`, `bridge_indicator_topic`, and incremental `fact_indicator_values`).
  - **Gold Analytics (`gold`):** Produces **5 BI-ready Analytical Marts**, including `mart_indicator_growth` (YoY/5-year/10-year growth via affected-slice incremental `merge`), `mart_country_macro_wide`, region/income summaries, and data coverage reports.
  - **Error (`error`):** Consolidates Bronze, Silver, Gold anomalies and `dbt test` alerts into `error.dq_error_logs`.

### 6.3. Load & Orchestration
- Streams each validated Parquet file into `bronze` tables via PostgreSQL `COPY` inside an atomic transaction.
- Supports 3 load modes (`append`, `upsert`, `replace`), skips already ingested batches (`skip_duplicate_batch: true`), and retries transient DB connection failures (`db_max_retries: 3`).
- Provides **`--load-only`** (`parquet_to_bronze` in Airflow) to replay existing Parquet files from disk without hitting the API.
- Orchestrated by a single unified **Airflow 3.4.0** DAG with **26 tasks**: branches across 3 Bronze modes (`api_to_bronze`, `parquet_to_bronze`, `skip_bronze`) and executes **17 dbt models as 17 independent tasks** organized into 4 `TaskGroup`s (`silver_layer`, `gold_star_schema`, `gold_analytics_marts`, `quality_and_docs`). Each task uses an isolated `--target-path /tmp/dbt_targets/<model>` for safe parallel execution and per-model retry/clear.

---

## 7. Data Modeling

The PostgreSQL warehouse (`WorldBank_DWH`) is organized into **5 schemas**:

| Schema | Role | Tables / Models |
|--------|------|-----------------|
| `bronze` | Raw API payloads preserved as received | `raw_worldbank_countries`, `raw_worldbank_indicator_metadata`, `raw_worldbank_indicators` |
| `elt_metadata` | Pipeline state & checkpoint tracking | `ingestion_runs`, `ingestion_checkpoints` |
| `silver` | Cleaned, standardized & enriched data | `stg_worldbank_countries`, `stg_worldbank_indicator_metadata`, `stg_worldbank_indicator_values` *(inc)*, `int_indicator_topics`, `int_indicator_completeness` |
| `gold` | Star Schema + Analytical Marts | **Core (6):** `dim_country`, `dim_indicator`, `dim_year`, `dim_topic`, `bridge_indicator_topic`, `fact_indicator_values` *(inc)*<br>**Marts (5):** `mart_country_macro_wide`, `mart_indicator_growth` *(inc)*, `mart_region_income_summary`, `mart_data_coverage_by_indicator`, `mart_data_coverage_by_country` |
| `error` | Quarantine & DQ test audit log | `dq_error_logs` *(inc)* |

### Gold Layer Star Schema Diagram

```mermaid
erDiagram
    dim_country ||--o{ fact_indicator_values : "country_key"
    dim_indicator ||--o{ fact_indicator_values : "indicator_key"
    dim_year ||--o{ fact_indicator_values : "year_key"
    dim_indicator ||--o{ bridge_indicator_topic : "indicator_key"
    dim_topic ||--o{ bridge_indicator_topic : "topic_key"

    dim_country {
        varchar country_key PK
        varchar country_iso3 UK
        varchar country_name
        varchar region_name
        varchar income_level_name
        boolean is_aggregate
    }

    dim_indicator {
        varchar indicator_key PK
        varchar indicator_code UK
        varchar indicator_name
        boolean is_additive
        varchar quality_tier
        numeric null_rate_since_2000
    }

    dim_year {
        integer year_key PK
        integer decade
        varchar period_group
    }

    dim_topic {
        varchar topic_key PK
        varchar topic_id UK
        varchar topic_name
    }

    bridge_indicator_topic {
        varchar bridge_key PK
        varchar indicator_key FK
        varchar topic_key FK
        numeric weighting_factor
    }

    fact_indicator_values {
        varchar fact_key PK
        varchar country_key FK
        varchar indicator_key FK
        integer year_key FK
        double indicator_value
        timestamptz ingested_at
    }
```

---

## 8. Data Quality & Testing

Data quality is enforced continuously from Parquet creation through final analytics models:

- **Parquet integrity verification (`src/storage/parquet_io.py`):** Every written Parquet file is checked for a valid footer, matching row count, required metadata columns, and matching `batch_id`. Corrupt files are automatically re-extracted from the API.
- **Auto-recovery & quarantine:** Rows missing `country_iso3` in Bronze are recovered in Silver using `country_iso2` (`action_taken = 'RECOVERED_IN_SILVER'`). Unrecoverable rows or years outside `[1960, 2100]` are quarantined (`QUARANTINED`) away from clean tables.
- **102 automated dbt tests:**
  - **Generic tests:** Validate `not_null`, `unique`, `relationships` (referential integrity across the entire Star Schema), `accepted_values`, and composite keys via `dbt_utils.unique_combination_of_columns`.
  - **Singular SQL tests:**
    - `assert_bridge_weighting_sums_to_one.sql`: guarantees `weighting_factor` sums to `1.0` per indicator (preventing double counting when grouping by topic).
    - `assert_observation_parity.sql` checks that facts match the latest non-null Silver observations.
    - `assert_no_lcu_comparisons.sql` blocks rankings and cross-country statistics in local currencies.
    - `assert_no_orphan_topics_for_indicators.sql`: guarantees 100% of indicators in `dim_indicator` map to `bridge_indicator_topic`.
- **Centralized error log (`error.dq_error_logs`):** Consolidates Bronze schema issues, Silver orphan keys, Gold business anomalies (negative GDP/population, unemployment outside `[0, 100]`), and `TEST_ALERT` records captured automatically by the `on-run-end` macro `log_dbt_test_errors`.

Run the full dbt data quality test suite:

```bash
dbt test --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
```

---

### Regression checks

Run `python -m pytest -q` for the offline planner and checkpoint tests. On pull requests, [CI](.github/workflows/ci.yml) also loads synthetic observations into an empty `worldbank_ci` database. It checks withdrawals, recovery, full-refresh parity, currency units and dbt tests.

CI imports the DAG in Airflow 3.4.0. The `check_observation_parity` task runs after the fact merge and before the three value marts. Coverage marts use completeness data separately. The final test task runs the remaining checks before docs generation.

An explicit NULL for an existing observation withdraws it. A key missing from a partial API response does not. Rebuild once from complete Bronze data when upgrading with `{"bronze_mode":"skip_bronze","dbt_full_refresh":true}`. For recovery and local checks see the [dbt guide](dbt_transform/README.md).

Local currency units (`currency_lcu`) retain country-level time series but have no cross-country ranks, totals or distribution statistics.

## 9. Installation & Configuration

### Prerequisites

- **Python** 3.12+ (for local CLI execution)
- **PostgreSQL** 18 for the target `WorldBank_DWH` database (Airflow metadata uses PostgreSQL 16 in Docker Compose)
- **Docker** and **Docker Compose** (recommended for Airflow 3.4.0)

### Installation

1. **Clone the repository:**

```bash
git clone https://github.com/phamminhtoan-de/worldbank-elt-pipeline.git
cd worldbank-elt-pipeline
```

2. **Create a Python virtual environment and install dependencies (for local CLI runs):**

```bash
python -m venv .venv
# Windows (PowerShell)
.\.venv\Scripts\Activate.ps1
# Linux / macOS
source .venv/bin/activate

pip install -r requirements.txt
pip install "dbt-core==1.12.7" "dbt-postgres==1.11.0"
```

3. **Install dbt packages:**

```bash
dbt deps --project-dir dbt_transform --profiles-dir dbt_transform
```

### Environment Configuration

Copy `.env.example` to `.env`:

```bash
cp .env.example .env
```

Fill in PostgreSQL Data Warehouse credentials (`TGT_DB_*`), World Bank API settings (`WORLD_BANK_*`), and Docker Airflow 3 settings (`AIRFLOW_*`) in `.env`. Ensure the `WorldBank_DWH` database is running on PostgreSQL.

---

## 10. Execution & Monitoring

### Option 1: Apache Airflow + Docker Compose (Recommended)

Build and start the Airflow 3.4.0 stack:

```bash
docker compose up -d --build
```

Open the Airflow Web UI at **http://localhost:8080** (credentials from `.env`, default `airflow` / `airflow`), unpause DAG `worldbank_elt_pipeline`, and click **Trigger DAG w/ config** to select one of three modes:

| `bronze_mode` | Execution Behavior |
|---------------|--------------------|
| `api_to_bronze` | Calls World Bank API → writes Parquet (`data/`) → loads PostgreSQL `bronze` → runs 17 dbt models → Test & Docs |
| `parquet_to_bronze` | Skips API calls; loads existing Parquet files (`--load-only`) → `bronze` → runs 17 dbt models → Test & Docs |
| `skip_bronze` | Skips Bronze entirely; runs dbt Silver → Gold → Error → Test & Docs |

Additional Trigger parameters: `data_dir` (default `data`), `fresh` (`false`), `max_indicators` (`500`), and `dbt_full_refresh` (`false`).

### Option 2: Local CLI

**1. Ingest the Bronze layer (Python):**

```bash
# Full run: API -> Parquet -> PostgreSQL Bronze (with auto-resume & incremental)
python main.py --max-indicators 500

# Load existing Parquet files from disk only (no API calls)
python main.py --load-only --data-dir data

# Start a fresh run instead of resuming previous checkpoints
python main.py --fresh --mode append
```

**2. Run dbt transformations, tests, and documentation:**

```bash
dbt run --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
dbt test --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
dbt docs generate --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
dbt docs serve --project-dir dbt_transform --profiles-dir dbt_transform
```

### Monitoring & Logging

- **Airflow Web UI (`http://localhost:8080`):** Monitor all **26 tasks** (durations, task logs, and independent Clear/Retry for each of the 17 dbt models across 4 `TaskGroup`s).
- **Data quality audit log (`error.dq_error_logs`):** Query recovered (`RECOVERED_IN_SILVER`), quarantined (`QUARANTINED`), business-flagged, and `dbt test` (`TEST_ALERT`) records in one place, complete with `JSONB` payloads and `dbt_invocation_id`.
- **Interactive documentation (`dbt Docs`):** Browse table/column descriptions (maintained directly in dbt YAML schemas), compiled SQL, and the Lineage Graph via `dbt docs serve`.
- **Centralized log files:** Python and dbt execution logs are consolidated in `logs/pipeline.log` and `logs/dbt.log`.

---

## 11. Results & Future Improvements

### Results & Output

Once complete, the pipeline delivers:

- **PostgreSQL Data Warehouse (`WorldBank_DWH`):**
  - **Gold Star Schema:** `dim_country` (separating 217 sovereign countries from 79 aggregate entities via `is_aggregate`), `dim_indicator` (500+ indicators with `is_additive` and `quality_tier`), `dim_year`, `dim_topic`, weighted `bridge_indicator_topic`, and `fact_indicator_values`.
  - **5 Gold Analytical Marts:**
    - `mart_country_macro_wide`: Wide pivoted table of core macroeconomic indicators (GDP, GDP per capita, population, inflation, unemployment, trade, etc.) by country and year.
    - `mart_indicator_growth`: 1-year (YoY), 5-year, and 10-year growth/change metrics maintained via incremental `merge`.
    - `mart_region_income_summary`: Regional and income-group aggregations (safely filtered by `is_aggregate = false` and `is_additive`).
    - `mart_data_coverage_by_indicator` & `mart_data_coverage_by_country`: Data coverage and NULL-rate reports from 2000 onward.
- **Data Quality Audit Log (`error.dq_error_logs`):** Queryable table tracking all recovered, quarantined, flagged, and `dbt test` alert records with raw `JSONB` payloads and `dbt_invocation_id`.
- **Airflow 3.4.0 Operational View:** Visual status across all **26 tasks** with independent Clear/Retry for each of the 17 dbt models at `http://localhost:8080`.
- **Interactive Data Catalog (`dbt Docs`):** Complete model/column metadata defined in dbt YAML files, compiled SQL, and Lineage Graph via `dbt docs serve`.
- **Centralized Logs:** Consolidated Python and dbt logs saved at `logs/pipeline.log` and `logs/dbt.log`.

### Future Improvements

- **Object Storage Staging (MinIO / S3):** Move Raw Parquet staging from local `data/` directories to S3-compatible object storage to decouple storage and support multi-node execution.
- **BI reporting:** Connect Gold marts to dashboards.

---

## 12. References & Author

### References

- [World Bank Indicators API v2 Documentation](https://datahelpdesk.worldbank.org/knowledgebase/articles/889392-about-the-indicators-api-documentation)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Core Documentation](https://docs.getdbt.com/docs/introduction)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)

### Author

- **Author:** Toan Pham ([@phamminhtoan-de](https://github.com/phamminhtoan-de) · phamminhtoan318@gmail.com)
