# Banking Complaints Data Platform — Credit Cards

**Course:** Big Data Frameworks (020IABDM2) · Master's in Artificial Intelligence  
**Domain:** Credit Cards · **Data source:** [CFPB Consumer Complaint Database](https://www.consumerfinance.gov/data-research/consumer-complaints/)

## Overview

A reproducible local Big Data platform that ingests public consumer complaints, preserves source files, applies Spark-based domain filtering and data-quality checks, loads unique complaint records into MongoDB, and presents analytical findings in Streamlit. It supports both historical loading and scheduled incremental ingestion.

The intended users are public-interest financial oversight analysts and financial-service operations managers. The platform analyzes _reported complaints_, not all customers or transactions, and does not establish whether individual allegations are true.

### Objectives

- Preserve historical and incremental CFPB source data with manifests and checksums.
- Filter to the approved Credit Cards domain; clean, validate, and deduplicate records using Apache Spark.
- Maintain a unique complaint record per CFPB Complaint ID in MongoDB.
- Build and reconcile six analytical aggregate collections.
- Provide an interactive dashboard, reproducible analyses, and automated validation.
- Process newly received complaints with a scheduled, recoverable incremental workflow.

## Architecture

```text
CFPB historical CSV ZIP                CFPB complaint search API
          |                                      |
          +----------------+---------------------+
                           |
                    Python ingestion
                           |
                 MinIO raw object storage
                           |
                   Apache Spark / PySpark
                 domain + quality checks
                           |
                 Curated Parquet + reports
                           |
                    MongoDB complaints
                    + six aggregates
                           |
                    Streamlit dashboard
```

**Stack:** Python, Docker Compose, Apache Spark 3.5.5 / PySpark, MinIO, MongoDB, Streamlit, Git. Spark runs in a Docker container; a separate Windows Spark installation is not required. Docker Desktop with WSL 2 is used for the local environment.

## Repository layout

| Location      | Purpose                                                                    |
| ------------- | -------------------------------------------------------------------------- |
| `ingestion/`  | Historical and incremental CFPB extraction; raw MinIO uploads              |
| `processing/` | Spark transformations, domain rules, quality checks, Parquet outputs       |
| `database/`   | MongoDB connection, indexes, loading, incremental merge, aggregate refresh |
| `analytics/`  | MongoDB queries, benchmarks, reproducible analytical findings              |
| `dashboard/`  | Streamlit application                                                      |
| `scripts/`    | Pipeline orchestration, scheduling, window control, utilities              |
| `tests/`      | Automated tests, validation scripts, synthetic end-to-end test             |
| `config/`     | Credit Card classification and quality configuration                       |
| `docs/`       | Architecture, runbook, policies, analytical interpretation, evidence       |
| `logs/`       | Local execution logs, checkpoint, and pipeline reports                     |

## Prerequisites and setup

The tested local setup uses **Windows 11**, **Docker Desktop with WSL 2**, **Docker Compose**, **Python**, and **Git**. MongoDB Compass is optional.

Run commands from the repository root in **PowerShell**. Create the local environment configuration, replace placeholder credentials, and keep `.env` out of Git:

```powershell
Copy-Item .env.example .env
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-ingestion.txt
python -m pip install -r requirements-database.txt
python -m pip install -r requirements-dashboard.txt
python -m pip check
```

Configure MinIO credentials, the bucket, CFPB source URL, and local download directory in `.env` as appropriate. Do not commit credentials or full datasets.

Start and inspect the local services:

```powershell
docker compose config --quiet
docker compose pull
docker compose --profile processing up -d
docker compose --profile processing ps
```

| Service                  | Local endpoint                                       |
| ------------------------ | ---------------------------------------------------- |
| MongoDB                  | `localhost:27017` (authentication database: `admin`) |
| MinIO API                | `http://localhost:9000`                              |
| MinIO Console            | `http://localhost:9001`                              |
| Streamlit (when started) | `http://localhost:8501`                              |

Inspect infrastructure logs with `docker compose logs --tail=50 mongodb` and `docker compose logs --tail=50 minio`. To stop services without deleting persistent volumes, use `docker compose down`. **Do not use `docker compose down -v`** unless intentionally resetting local data.

For operational procedures, see [`docs/runbook.md`](docs/runbook.md).

## Historical data ingestion and processing

The historical source is the [official CFPB CSV ZIP](https://files.consumerfinance.gov/ccdb/complaints.csv.zip). The ingestion script uses an existing archive at `data/downloads/complaints.csv.zip` when available, otherwise downloads the source. The manifest records whether the method was `local_archive` or `official_download`; local archive reuse is **not** independent verification against a CFPB-published checksum.

```powershell
python ingestion/historical_ingestion.py
```

Each run stores the original ZIP, extracted CSV, and JSON manifest in the MinIO bucket `banking-complaints`, under a dated, run-specific prefix:

```text
raw/cfpb/full_load/ingest_date=YYYY-MM-DD/run_id=<run-id>/
    complaints.csv.zip
    complaints.csv
    manifest.json
```

The manifest includes source method, run ID, record and column counts, sizes, object keys, and SHA-256 checksums. Historical ingestion preserves all source rows; Credit Card domain filtering happens downstream.

Start the Spark service if needed, then inspect or process the historical dataset:

```powershell
docker compose --profile processing up -d spark
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/spark_smoke_test.py
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/inspect_historical.py
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/process_credit_cards.py
python tests/validate_processed.py
python processing/upload_processed.py
```

The approved domain rules are in `config/credit_card_rules.json`: the legacy `Credit card` category is included, while the mixed `Credit card or prepaid card` category is included only for approved sub-products. Prepaid-only complaints are excluded. Processing normalizes fields and dates, validates complaint IDs and received dates, deduplicates by Complaint ID, derives time and receipt-to-company-lag fields, and produces curated, rejected, duplicate, suspicious, and aggregate outputs.

**Historical processing checkpoint:**

| Metric                                         |       Count |
| ---------------------------------------------- | ----------: |
| Complete historical CFPB source rows           |  18,699,649 |
| Non-domain rows                                |  18,157,716 |
| Credit Card domain candidates                  |     541,933 |
| Rejected historical rows                       |           0 |
| Duplicate historical rows                      |           0 |
| Curated historical complaints                  | **541,933** |
| Suspicious historical rows retained with flags |       1,162 |

Both historical reconciliation equations passed: `18,699,649 = 18,157,716 + 541,933` and `541,933 = 0 + 0 + 541,933`. These are **historical processing figures**, not the latest combined MongoDB total. Production quality-gate rules and their testing are described in [`docs/quality_policy.md`](docs/quality_policy.md). The latest quality-rule additions were validated without rerunning the original historical load; therefore, do not assume all newly added classifications were backfilled into historical Parquet/MongoDB records.

## MongoDB storage and analytical aggregates

The database is `credit_cards_complaints`. Each complaint uses the CFPB Complaint ID as its MongoDB `_id`, preventing duplicate complaint identities. The historical loader reads curated Parquet in batches and uses bulk upserts. Indexes support date, year-month, company, state, issue, and combined company/date filtering.

```powershell
python database/mongo_connection.py
python database/create_indexes.py
python database/load_mongodb.py
python tests/validate_mongodb.py
python analytics/mongodb_queries.py
python analytics/index_benchmark.py
```

**Important:** `database/load_mongodb.py` is a historical loading command; it is not required for routine incremental updates. Do not rerun loading or apply commands merely to inspect an already populated database.

The six aggregate collections are `monthly_trends`, `issue_statistics`, `company_statistics`, `state_statistics`, `channel_statistics`, and `response_statistics`. Their summed complaint counts are validated against the complete complaint collection. Aggregate refresh stages and checks replacement collections; replacing the six live collections is sequential rather than one atomic transaction.

## Incremental ingestion and scheduling

The incremental pipeline requests CFPB CSV data for the supported product categories and received dates, preserves raw CSVs/manifests in MinIO, processes them with Spark, and idempotently merges new or changed complaints into MongoDB. The collector checks reported API counts against downloaded CSV rows. A **two-day rolling lookback** refreshes overlapping dates to help capture late-arriving complaints; it cannot guarantee discovery of every late publication indefinitely.

Raw incremental objects use:

```text
raw/cfpb/incremental/ingest_date=YYYY-MM-DD/
    product=<product-slug>/run_id=<run-id>/
        complaints.csv
        manifest.json
```

The orchestration script performs extraction/reuse, raw upload, Spark processing, quality-gate validation, merge preview/apply, aggregate refresh when necessary, and reconciliation. It writes execution reports under `logs/incremental_pipeline/` and uses a local lock to prevent overlapping orchestrated apply runs.

**Inspect a specific received date without applying changes:**

```powershell
python scripts/run_incremental_pipeline.py --date 2026-11-13
```

**Apply a specific validated date (modifies MongoDB when changes are present):**

```powershell
python scripts/run_incremental_pipeline.py --date 2026-11-13 --apply
```

The original November 13 test extracted 17 eligible complaints, inserted 17 new records, and later passed a repeat run without duplicate inserts. This is a **historical integration-test checkpoint**, not the total incremental contribution as of November 23.

### Automated daily operation

Windows Task Scheduler task **`BankingComplaintsIncremental`** is configured for **8:00 PM local Windows time**. Its entry point is `scripts/scheduled_incremental.py`, which uses `scripts/run_incremental_window.py`. The controller processes up to seven days per window, applies a two-day lookback, and maintains its checkpoint in `logs/incremental_pipeline/watermark.json`.

```powershell
Get-ScheduledTask -TaskName "BankingComplaintsIncremental"
Get-ScheduledTaskInfo -TaskName "BankingComplaintsIncremental"
```

The **first unattended execution was successfully verified on November 17, 2026**, and later task execution was observed again. The task requires Windows to be running and the necessary Docker services to be available; it is **not** an always-on cloud deployment. A successful Task Scheduler result should be corroborated with pipeline logs and validation evidence.

For a non-mutating window preview, use a date appropriate to the period being inspected, for example:

```powershell
python scripts/run_incremental_window.py --through 2026-11-16 --max-days 7
```

For operational recovery and safe handling of stale lock files, consult [`docs/runbook.md`](docs/runbook.md). Do not delete a lock without first verifying that no pipeline process is running.

## Analytical questions and findings

The platform addresses the five questions defined in [`docs/project_charter.md`](docs/project_charter.md):

1. How do complaint volumes change over time?
2. Which issues and sub-issues are most frequent?
3. How have submission channels changed?
4. How do response categories and timeliness vary?
5. How do patterns differ across states and companies?

Regenerate the **read-only MongoDB analytical snapshot** with:

```powershell
python analytics/final_findings.py
```

This writes `docs/evidence/phase8/analytical_findings.json`. The November 23 snapshot covers **542,213** complaints, **16 annual periods**, and **180 monthly periods**. Selected findings include:

| Measure                           | Verified finding                          |
| --------------------------------- | ----------------------------------------- |
| Highest completed-year volume     | 2025: 89,978 complaints                   |
| Most frequent issue               | Purchase shown on statement: 116,571      |
| Most frequent available sub-issue | Unresolved purchase dispute: 84,160       |
| Leading submission channel        | Web: 458,085                              |
| Web channel share, 2024 → 2025    | Approximately 91.9% → 93.2%               |
| Leading response category         | Closed with explanation: 359,180          |
| Timely-response rate              | 99.25% (538,135 Yes; 4,078 No; 0 unknown) |
| Highest state count               | California: 74,601                        |
| Highest company count             | Capital One Financial Corporation: 70,366 |

For interpretations, precise category names, limitations, and supporting calculations, see [`docs/analytical_questions.md`](docs/analytical_questions.md). The 2026 period is incomplete as of the snapshot; raw company/state counts are **not** population- or customer-adjusted rates. Response timeliness does not imply customer satisfaction.

## Streamlit dashboard

Launch the application after starting MongoDB and activating the Python environment:

```powershell
docker compose up -d
.\.venv\Scripts\Activate.ps1
streamlit run dashboard/app.py
```

Open `http://localhost:8501`. The dashboard contains **five analytical sections**: Overview, Monthly Trends, Issues & Companies, Geography, and Responses & Channels. It supports received-date, company, state, issue, and submission-channel filters; monthly/yearly charts; sub-issue analysis; response timeliness; receipt-to-referral interval analysis; and data completeness metrics. The dashboard presents aggregated analytical results rather than individual complaint records, in accordance with Section 8 of the project requirements.

The dashboard contains **five analytical sections**: Overview, Monthly Trends, Issues & Companies, Geography, and Responses & Channels. It supports received-date, company, state, issue, and submission-channel filters; monthly/yearly charts; sub-issue analysis; response timeliness; and receipt-to-referral interval analysis.

The dashboard presents aggregated analytical results rather than individual complaint records, in accordance with Section 8 of the project requirements. It uses a five-minute analytics cache. Recent months may be incomplete, and date-filtered partial periods should not be compared directly with complete periods.

## Validation and current status

Run the project validation suite from the repository root with Docker services available:

```powershell
python tests/run_all_validations.py
```

**Latest full validation:** November 23, 2026 — **11/11 validation groups passed**, ending with `PROJECT_VALIDATION_SUCCESS`. Coverage includes quality-gate tests, incremental collector/count completeness, merge and idempotency, processed-data and MongoDB validation, dashboard checks, Spark transformations and production quality rules, watermark recovery, and pipeline locking. A separate controlled synthetic end-to-end run passed with `AUTOMATED_E2E_VALIDATION_SUCCESS`.

| Latest validated state                       |                 Result |
| -------------------------------------------- | ---------------------: |
| MongoDB unique Credit Card complaints        |            **542,213** |
| Analytical aggregate collections             |                  **6** |
| Aggregate reconciliation                     | **Passed for all six** |
| Full validation groups                       |       **11/11 passed** |
| Historical curated complaints (initial load) |            **541,933** |

The analytical snapshot was regenerated on November 23, 2026. Live totals may increase after scheduled incremental runs; refresh the evidence before quoting a newer database state.

Useful evidence and documentation:

- [`docs/project_charter.md`](docs/project_charter.md) — scope, objectives, original questions, success criteria.
- [`docs/architecture.md`](docs/architecture.md) — component architecture.
- [`docs/runbook.md`](docs/runbook.md) — operations and troubleshooting.
- [`docs/quality_policy.md`](docs/quality_policy.md) — domain and production data-quality policy.
- [`docs/spark_processing.md`](docs/spark_processing.md) — Spark transformation details.
- [`docs/mongodb_integration.md`](docs/mongodb_integration.md) — database design and validation.
- [`docs/phase7_dashboard.md`](docs/phase7_dashboard.md) — Streamlit dashboard implementation, analytical sections, interactive filters, validation, and limitations.
- [`docs/analytical_questions.md`](docs/analytical_questions.md) — findings and interpretations.
- `docs/evidence/phase8/analytical_findings.json` — reproducible analytical counts.
- `docs/evidence/e2e_validation_summary.md` — controlled end-to-end validation evidence.

## Limitations and future work

- CFPB complaint records are not representative of all credit-card customers, transactions, or experiences; complaint allegations are not independently adjudicated by this platform.
- Counts are not normalized by customer base, population, or transaction volume and cannot establish company service-quality rankings or causality.
- Some source fields, including sub-issues and states, may be missing or unavailable.
- Receipt-to-company lag is not complaint resolution time; a timely-response flag is not a satisfaction measure.
- Late-arrival coverage is limited by the configured rolling lookback and source API behavior.
- Scheduled execution depends on the local Windows machine and Docker services being available.
- Six aggregate replacements are sequential; more robust recovery, monitoring, and deployment to an always-on environment are future improvements.
- Full datasets, local secrets, and generated sample exports must not be committed to the repository.

**Project status:** Historical and incremental ingestion, MinIO storage, Spark processing, MongoDB serving, analytical reporting, the five-section Streamlit dashboard, scheduled execution, and automated technical validation are implemented. The dashboard presents aggregated analytical results in accordance with the project requirements.
