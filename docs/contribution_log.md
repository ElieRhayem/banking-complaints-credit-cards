# Individual Contribution Log — Credit Cards Platform

## Context
Course: 020IABDM2 Big Data Frameworks, Master's in Artificial Intelligence. The project was completed individually with lecturer approval, rather than with the five-person team structure described in the standard brief. This log records responsibilities and repository evidence; it is **not** a substitute for the required individual reflection.

## Work completed (repository-supported)
| Phase | Contribution | Supporting files / evidence |
|---|---|---|
| 1 — Planning and setup | Defined Credit Cards scope, architecture, local Python/WSL2/Docker setup and Git repository | `docs/project_charter.md`, `README.md`, `.env.example`, `docker-compose.yml` |
| 2 — Historical acquisition | Implemented full CFPB CSV ZIP ingestion with local archive reuse/download fallback, raw MinIO storage, checksums and manifest | `ingestion/historical_ingestion.py`, `docs/evidence/historical_ingestion_manifest.json` |
| 3 — Spark processing | Implemented explicit source schema, credit-card classification, cleaning, date parsing, deduplication, derived fields, Parquet output and quality reports | `processing/process_credit_cards.py`, `config/credit_card_rules.json`, `docs/spark_processing.md`, `docs/quality_policy.md` |
| 4 — MongoDB | Implemented curated bulk load/upserts, indexes, six analytical aggregates, reconciliation and index benchmark | `database/`, `docs/mongodb_integration.md`, `docs/evidence/phase5/` |
| 5 — Incremental pipeline | Built date/product CFPB extraction, raw uploads, incremental Spark processing, idempotent MongoDB merging, aggregate refresh and orchestration | `ingestion/incremental_ingestion.py`, `ingestion/upload_incremental.py`, `processing/process_incremental.py`, `database/merge_incremental.py`, `scripts/run_incremental_pipeline.py` |
| 6 — Dashboard and analytics | Implemented Streamlit dashboard and reproducible analytical scripts | `dashboard/app.py`, `analytics/`, `docs/evidence/phase7/`, `docs/evidence/phase8/` |
| 7 — Recovery and automation | Added snapshot selection, Spark quality gate, failure simulation, two-day lookback controller, watermark and Windows scheduling entry point | `scripts/select_incremental_snapshot.py`, `scripts/test_quality_gate.py`, `tests/test_quality_gate.py`, `scripts/run_incremental_window.py`, `scripts/scheduled_incremental.py` |
| 8 — Documentation and reproducibility | Added pinned Python dependency files, sample exporter, runbook, dictionary and architecture documentation | `requirements-*.txt`, `scripts/create_development_sample.py`, `docs/` |

## Verified milestones and caveats
- Historical curated output: 541,933 complaints.
- Incremental validation first increased the MongoDB collection to 541,950, with an idempotent rerun.
- Later incremental processing through November 16, 2026 yielded 542,071 validated complaints and six reconciled aggregates.
- Intentional invalid-quality-report test rejected the report, prevented MongoDB writes and restored the previous snapshot selection.
- A 1,000-record development sample was generated locally.
- The daily 8:00 PM Windows task was configured and enabled; the first unattended execution was **pending verification** when this log was drafted.

## Decisions and trade-offs
- Used the full historical ZIP rather than a filtered export to avoid the CFPB filtered-CSV size limit.
- Used date- and product-bounded incremental requests because the tested CSV endpoint did not honor offset pagination; this approach requires an explicit truncation guard and has coverage limits for unusually large windows.
- Used a two-day overlap and complaint-ID upserts to address delayed publication without duplicate insertion.
- Chose six materialized MongoDB summaries for responsive dashboard queries, while acknowledging sequential replacement is not fully atomic.
- Kept raw datasets, secrets, logs and local generated CSVs outside Git.

## Before submission — personal confirmation
Review the phase descriptions for accuracy, add any actual work dates and the Git commit hash, and attach the required 500–750-word individual reflection separately. Do not claim that unattended scheduling or unexecuted tests have passed until evidence exists.
