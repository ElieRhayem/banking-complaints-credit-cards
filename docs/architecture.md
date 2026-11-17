# System Architecture — Banking Complaints Data Platform (Credit Cards)

## Purpose and scope
This local, reproducible batch data platform collects public CFPB consumer complaints, retains original data, processes the approved Credit Cards domain, serves curated records and summaries in MongoDB, and presents descriptive analytics in Streamlit. It is **not** a real-time streaming platform or a fraud-detection system.

## Logical architecture

```mermaid
flowchart TD
    A[CFPB full CSV ZIP] --> B[Python historical collector]
    C[CFPB complaint search API] --> D[Python date/product incremental collector]
    B --> E[(MinIO: immutable raw ZIP, CSV, manifests)]
    D --> E
    E --> F[Apache Spark: validation, filtering, deduplication, derived fields]
    F --> G[Curated Parquet and quality reports]
    G --> H[(MongoDB: complaints and six aggregates)]
    H --> I[Streamlit dashboard]
    H --> J[Python analytical scripts and saved evidence]
    K[Windows Task Scheduler] --> L[Scheduled incremental controller]
    L --> D
    L --> M[Watermark, selection and execution logs]
```

## Component responsibilities
| Component | Location | Responsibility |
|---|---|---|
| Historical collector | `ingestion/historical_ingestion.py` | Reuse a local official ZIP when available or download it; preserve ZIP/CSV; compute manifest and SHA-256 checksums |
| Incremental collector | `ingestion/incremental_ingestion.py` | Date- and product-scoped CFPB CSV extraction with source metadata and validation |
| Raw storage | MinIO bucket `banking-complaints` | Preserve raw artifacts in dated, run-specific paths |
| Historical Spark job | `processing/process_credit_cards.py` | Explicit source schema, domain filtering, date validation, normalization, deduplication, curated Parquet, quality reporting |
| Incremental Spark job | `processing/process_incremental.py` | Apply corresponding transformations and validate incremental source artifacts |
| Serving layer | `database/` | Bulk load/upsert complaint documents, create indexes, merge increments and refresh six aggregate collections |
| Analysis | `analytics/` | Reproducible queries, benchmarks, and saved findings |
| Dashboard | `dashboard/app.py` | Query MongoDB for filtered analytical views and limited complaint exploration |
| Orchestration | `docker-compose.yml`, `scripts/run_incremental_pipeline.py` | Start infrastructure and execute bounded incremental runs |
| Scheduler | `scripts/scheduled_incremental.py`, `scripts/run_incremental_window.py` | Run daily, overlap previous dates, and maintain successful-date checkpoint |

## Data layers and lineage
1. **Raw:** Historical files under `raw/cfpb/full_load/ingest_date=.../run_id=.../`; incremental files under `raw/cfpb/incremental/ingest_date=.../product=.../run_id=.../`. Manifests record provenance, counts and/or checksums.
2. **Curated:** Spark produces complaint-level Parquet, rejected/duplicate/suspicious outputs, aggregates and JSON quality reports under local `data/processed/` and the corresponding uploaded artifacts.
3. **Serving:** MongoDB database `credit_cards_complaints`, collection `complaints`, plus `monthly_trends`, `issue_statistics`, `company_statistics`, `state_statistics`, `channel_statistics`, `response_statistics`.
4. **Consumption:** Streamlit and analytics scripts read the serving layer, **not** the raw CFPB files.

## Identity, dates and consistency
- Complaint ID is the stable business key; MongoDB uses its string representation as `_id`.
- Historical duplicates use a documented deterministic ordering based on received date, sent date and a stable source-row hash.
- Incremental merges use upserts to avoid creating duplicate complaint documents.
- Historical and incremental records converge on the same analytical fields and product-domain rules (`config/credit_card_rules.json`).
- The six aggregate collections are recalculated from the complaint collection and reconciled to its total. Aggregate replacements are sequential, **not** one atomic multi-collection transaction.
- Date received and date sent to company are different from actual complaint resolution time; `receipt_to_company_days` must not be described as resolution duration.

## Deployment and operational boundaries
- **MongoDB:** `mongo:8.0.38-noble`, localhost port 27017, persistent named volume, health check.
- **MinIO:** `cgr.dev/chainguard/minio:latest`, localhost ports 9000/9001, persistent named volume. The `latest` tag is mutable and is a reproducibility limitation.
- **Spark:** `apache/spark:3.5.5`, Compose `processing` profile, mounted project workspace, local execution with configured resource limits.
- **Windows host:** Python virtual environment, `.env` credentials, Windows Task Scheduler. The scheduler needs the computer awake, Docker services running and network access.
- The scheduler is configured daily for 8:00 PM local time; it processes through yesterday **UTC**, with a two-day overlap and seven-day maximum window. Its first unattended run was pending verification at documentation preparation time.
- Local state files and logs are excluded from Git; a fresh clone does not inherit the original workstation's watermark or MongoDB volumes.

## Analytical and ethical limits
Complaint counts reflect published CFPB complaints, not customer populations, market share, proven wrongdoing, confirmed fraud or company service quality. Recent months can be incomplete. Avoid displaying personal or fine-grained identifying details; restrict record exports to fields appropriate for a public classroom demonstration.

## Evidence and related documents
See `docs/quality_policy.md`, `docs/data_dictionary.md`, `docs/runbook.md`, `docs/evidence/`, `docs/spark_processing.md`, `docs/mongodb_integration.md`, and `docs/phase7_dashboard.md`.
