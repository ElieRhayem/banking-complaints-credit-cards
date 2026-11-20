# Banking Complaints Data Platform: Credit Cards

## Overview

A reproducible Big Data platform for collecting,
processing, storing, analysing, and visualising
public credit card complaints from the United States
Consumer Financial Protection Bureau (CFPB).

University course: Big Data Frameworks (020IABDM2)

Selected domain: Credit Cards

## Objectives

- Collect the historical CFPB complaint dataset.
- Implement an incremental API ingestion pipeline.
- Preserve original source data in MinIO.
- Clean, validate, and deduplicate records with Spark.
- Store curated complaints and aggregates in MongoDB.
- Analyse credit card complaint patterns.
- Build an interactive Streamlit dashboard.
- Demonstrate reproducibility and data quality.

## Architecture

CFPB Historical CSV ZIP + CFPB API
|
v
Python Ingestion
|
v
MinIO Raw Storage
|
v
Apache Spark / PySpark
|
v
Curated Data + Quality Reports
|
v
MongoDB
|
v
Streamlit Dashboard

Docker Compose coordinates the local services.

## Technology Stack

- Python
- Apache Spark / PySpark
- MinIO
- MongoDB
- Streamlit
- Docker Compose
- Git and GitHub

## Project Structure

- ingestion/ : Data collection
- processing/ : Spark and data quality
- database/ : MongoDB
- analytics/ : Reproducible analysis
- dashboard/ : Streamlit application
- tests/ : Automated tests
- config/ : Configuration
- docs/ : Technical documentation
- scripts/ : Operational scripts

## Data Source

CFPB Consumer Complaint Database

https://www.consumerfinance.gov/data-research/consumer-complaints/

## Analytical Scope

1. Complaint trends over time
2. Leading credit card issues and sub-issues
3. Submission channel distribution
4. Company response outcomes and timeliness
5. Geographic and organisational comparisons

## Limitations

CFPB complaint counts do not represent the total
number of customers or transactions.

The database is not statistically representative
of all consumer experiences.

Complaint totals must not be interpreted as
definitive company service-quality rankings.

## Installation and Execution

### Prerequisites

- Windows 11
- Docker Desktop with WSL 2
- Docker Compose
- Git
- Python
- MongoDB Compass (optional)

### Local Infrastructure Setup

#### Configuration

Create a local environment file:

```powershell
Copy-Item .env.example .env
```

Replace placeholder passwords with strong local credentials.

Do not commit `.env` to GitHub.

#### Start Infrastructure

```powershell
docker compose config --quiet
docker compose pull
docker compose up -d
docker compose ps
```

#### Service Access

MongoDB:

- Host: localhost
- Port: 27017
- Authentication database: admin

MinIO:

- API: http://localhost:9000
- Console: http://localhost:9001

#### View Logs

```powershell
docker compose logs --tail=50 mongodb
docker compose logs --tail=50 minio
```

#### Stop Infrastructure

```powershell
docker compose down
```

Named volumes preserve persistent data.

Do not use `docker compose down -v` unless
intentionally resetting all local service data.

#### Project Data Bucket

MinIO bucket: `banking-complaints`

Raw historical and incremental files will be
stored in dated object-storage partitions.

## Future Improvements

The historical ingestion, Spark processing, MongoDB integration, incremental pipeline, and interactive Streamlit dashboard have been implemented and validated.

Automated daily incremental ingestion has been configured using Windows Task Scheduler. A two-day rolling lookback is implemented to capture late-arriving complaints, and the incremental pipeline includes quality-gate validation and recovery safeguards.

Potential future improvements include:

- Deploying the scheduled pipeline on an always-on server or cloud environment.
- Expanding automated integration tests and operational monitoring.
- Improving recovery from failures occurring during multi-collection aggregate replacement.
- Optimizing incremental processing performance for larger daily workloads.

These improvements are outside the scope of the completed core implementation.

## Project Status

- Phase 1: Environment and GitHub repository initialization — Completed.
- Phase 2: Docker infrastructure (MongoDB and MinIO) — Completed.
- Phase 3: Historical CFPB ingestion and MinIO raw storage — Completed.
- Phase 4A: Apache Spark setup and historical data inspection — Completed.
- Phase 4B: Credit card filtering, cleaning, deduplication, and data quality — Completed.
- Phase 5: MongoDB loading and analytical queries — Completed.
- Phase 6A: Incremental CFPB CSV extraction — Completed.
- Phase 6B: Incremental raw-data upload to MinIO — Completed.
- Phase 6C: Incremental Spark processing — Completed.
- Phase 6D: Idempotent MongoDB incremental merging — Completed.
- Phase 6E: Analytical aggregate refresh and reconciliation — Completed.
- Phase 6F: Single-command incremental pipeline orchestration — Completed.
- Phase 7: Streamlit dashboard — Completed.
- Phase 8: Testing, documentation, and final demonstration — Completed.

Latest validated database size (November 20, 2026): **542,213 unique credit card complaints**, including incremental processing through November 20, 2026.

All six analytical aggregate collections reconcile with the latest validated database total.

Automated daily incremental ingestion is configured and enabled.

## Academic Context

Master's Degree in Artificial Intelligence
Course: Big Data Frameworks
Project: Banking Complaints Data Platform
Domain: Credit Cards

## Historical CFPB Ingestion

The historical ingestion pipeline processes the complete CFPB Consumer Complaint Database using a Python script.

The script supports two ingestion methods:

1. **Local archive:** If the official CFPB ZIP archive already exists locally, the script reuses it without downloading it again.
2. **Automatic download:** If the local archive is unavailable, the script downloads the historical dataset from the official CFPB source.

The pipeline validates the ZIP archive, extracts the CSV, counts complaint records, computes SHA-256 checksums, and uploads the original ZIP, extracted CSV, and ingestion manifest to MinIO object storage.

### Historical Ingestion Results

The historical ingestion pipeline successfully processed the CFPB Consumer Complaint Database.

The generated ingestion manifest reported:

- **Total complaint records:** 18,699,649
- **Source:** CFPB Consumer Complaint Database
- **Ingestion method:** Local archive reuse (`local_archive`)
- **Storage:** MinIO object storage
- **Artifacts:** Original ZIP, extracted CSV, and JSON manifest

The record count represents the complete historical dataset before filtering for credit card complaints.

The dataset is filtered, cleaned, and validated during the Apache Spark processing stage.

### Data Source

Official CFPB Consumer Complaint Database:

https://files.consumerfinance.gov/ccdb/complaints.csv.zip

The complete historical dataset is preserved during ingestion. Credit card complaints are subsequently filtered, cleaned, validated, and deduplicated using Apache Spark.

### Install Dependencies

Create and activate the Python virtual environment:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Install the required libraries:

```powershell
python -m pip install -r requirements-ingestion.txt
```

### Configure the Environment

Create the local environment configuration:

```powershell
Copy-Item .env.example .env
```

Configure the MinIO credentials, bucket, CFPB source URL, and download directory in `.env`.

The default local download directory is:

```text
data/downloads/
```

### Local Archive Support

If the historical CFPB ZIP archive has already been downloaded, place it at:

```text
data/downloads/complaints.csv.zip
```

The ingestion script automatically detects the existing archive, validates its ZIP format, and copies it into a unique execution directory.

If the archive is not present, the script automatically downloads it from the official CFPB URL.

This avoids unnecessary repeated downloads while maintaining a reproducible ingestion workflow.

### Execute Historical Ingestion

Run the ingestion pipeline from the project root:

```powershell
python ingestion/historical_ingestion.py
```

The script performs the following operations:

1. Generates a unique ingestion run ID and UTC timestamp.
2. Detects an existing local archive or downloads the official CFPB archive.
3. Validates and extracts the CSV file.
4. Counts the complaint records without loading the entire dataset into memory.
5. Computes SHA-256 checksums for both the ZIP and CSV files.
6. Uploads the original archive and extracted dataset to MinIO.
7. Generates and uploads a JSON ingestion manifest.
8. Logs ingestion progress and errors.

### Expected Raw Objects

Each successful ingestion run produces three objects in the MinIO bucket `banking-complaints`:

- `complaints.csv.zip` — Original historical archive.
- `complaints.csv` — Extracted historical dataset.
- `manifest.json` — Ingestion metadata, checksums, and record counts.

### Raw Storage Convention

```text
banking-complaints/
└── raw/
    └── cfpb/
        └── full_load/
            └── ingest_date=YYYY-MM-DD/
                └── run_id=<unique-run-id>/
                    ├── complaints.csv.zip
                    ├── complaints.csv
                    └── manifest.json
```

Each execution uses a unique run ID to avoid overwriting artifacts from previous runs.

### Ingestion Manifest

The manifest contains:

- Run ID and ingestion type.
- Ingestion status and UTC timestamps.
- Official CFPB source URL.
- Source method (`local_archive` or `official_download`).
- Local archive path when applicable.
- Original CSV filename.
- Complaint record count and column count.
- Column names.
- ZIP and CSV file sizes.
- SHA-256 checksums.
- MinIO bucket and object paths.

### Reproducibility and Data Integrity

The pipeline preserves the source ZIP and extracted CSV without modifying their contents.

SHA-256 checksums support file-integrity verification, while unique run IDs and dated storage paths preserve ingestion history.

The pipeline supports both local archive reuse and automatic downloading.

When using a local archive, the manifest records that the source method was `local_archive`. The source URL identifies the intended official dataset, but the script does not independently verify the local archive against a CFPB-published checksum.

### Logging

Execution logs are written to:

```text
logs/historical_ingestion.log
```

Logs contain ingestion progress, record-count milestones, upload activity, and errors.

### Data Processing

The historical ingestion stage preserves all complaint records.

Credit card filtering, data cleaning, deduplication, quality checks, and analytical transformations are performed in the Apache Spark processing stage.

## Apache Spark Processing

### Overview

Apache Spark is used as the distributed data-processing framework for the Banking Complaints Data Platform.

The processing layer is responsible for transforming the complete historical CFPB dataset into a cleaned, validated, and deduplicated dataset focused on credit card complaints.

Apache Spark runs inside a Docker container using PySpark, providing a reproducible processing environment without requiring a separate local Spark installation on Windows.

### Spark Environment

The configured Spark environment includes:

- **Apache Spark version:** 3.5.5
- **Java version:** 11.0.26
- **Execution mode:** Local mode using four worker threads
- **Spark driver memory:** 3 GB
- **Spark SQL shuffle partitions:** 8
- **Container image:** `apache/spark:3.5.5`
- **Container memory limit:** 7 GB
- **Container CPU limit:** 6 CPUs

The Spark service is managed through Docker Compose using the `processing` profile.

### Start Apache Spark

Start the Spark processing container:

```powershell
docker compose --profile processing up -d spark
```

Verify the running containers:

```powershell
docker compose --profile processing ps
```

Verify the installed Spark version:

```powershell
docker compose exec spark /opt/spark/bin/spark-submit --version
```

### Spark Smoke Test

A Spark smoke test is implemented in:

`processing/spark_smoke_test.py`

The test creates a small sample DataFrame containing three complaint records, executes a product aggregation, and verifies the expected record count.

Execute the smoke test:

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/spark_smoke_test.py
```

Successful execution produces:

`SPARK_SMOKE_TEST_SUCCESS`

This confirms that Spark can initialize, process DataFrames, execute aggregations, and complete a basic validation.

### Historical Dataset Inspection

The historical inspection script is located at:

`processing/inspect_historical.py`

It reads the extracted historical CFPB CSV using an explicit 15-column schema.

The inspection keeps source fields as strings to avoid premature type conversion and preserve the original values.

The historical dataset is accessed inside the Spark container through the project directory mounted at `/workspace`.

Execute the inspection:

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/inspect_historical.py
```

Successful execution produces:

`HISTORICAL_INSPECTION_SUCCESS`

### Historical Inspection Results

The historical dataset contains **18,699,649 complaint records** across **15 columns**.

The inspection identified the following credit-card-related product categories:

| Product category                       | Complaint records |
| -------------------------------------- | ----------------: |
| Credit card                            |           355,147 |
| Credit card or prepaid card            |           206,356 |
| Total potential credit card complaints |           561,503 |

These figures represent the historical dataset before credit card domain filtering, validation, and deduplication.

The category `Credit card or prepaid card` may include prepaid-card complaints. Therefore, its sub-product classifications must be inspected before determining the final Credit Cards dataset.

The historical transformation produced 541,933 curated credit card complaints after domain filtering, validation, and deduplication.

### Implemented Data Transformations

The historical Spark processing pipeline implements the following transformations:

1. Credit card domain filtering using documented product and sub-product rules.
2. Standardization of column names and categorical values.
3. Validation and normalization of complaint dates.
4. Validation of complaint identifiers.
5. Deduplication using Complaint ID.
6. Derivation of year, month, and year-month fields.
7. Calculation of receipt-to-company lag.
8. Identification and reporting of invalid or suspicious records.
9. Export of curated records and analytical aggregates in Parquet format.
10. Generation of data-quality and reconciliation reports.

### Data Quality and Reproducibility

The processing pipeline preserves the original historical data in MinIO.

Spark transformations operate on the extracted historical CSV without modifying the raw source.

The pipeline reports input counts, domain-filtered counts, rejected records, duplicate records, and final curated records.

The receipt-to-company lag represents the time between complaint receipt and transmission to the company. It must not be interpreted as complaint resolution time.

### Technical Documentation

Additional Spark processing details, configuration settings, transformation plans, and validation procedures are documented in:

`docs/spark_processing.md`

### Current Processing Status

Apache Spark installation, Docker integration, smoke testing, schema inspection, and historical product analysis have been completed successfully.

The Phase 4B processing pipeline implements Credit Cards domain filtering, data cleaning, validation, deduplication, analytical aggregation, and Parquet export.

The processing results are checked using a JSON quality report and reconciliation rules. Curated data and quality artifacts are uploaded to MinIO for downstream processing.

## Historical Credit Card Transformation

The historical processing pipeline is implemented in:

`processing/process_credit_cards.py`

### Source

- Source run ID: ede9a58571874947b68f1f81859d2a70
- Source records: 18,699,649
- Source columns: 15
- Source format: CSV

### Domain Classification

The legacy `Credit card` product is included.

The mixed `Credit card or prepaid card` product is
included only when its normalized sub-product is
explicitly approved in:

`config/credit_card_rules.json`

Prepaid-only complaints are excluded.

### Cleaning and Validation

- Trim whitespace.
- Convert blank strings to null.
- Parse received and sent dates.
- Validate numeric Complaint IDs.
- Reject invalid IDs and received dates.
- Normalize timeliness values.
- Derive year, month, and year-month.
- Calculate receipt-to-company lag.
- Flag suspicious date and categorical values.

### Deduplication

Complaint ID is the business identifier.

Duplicates are ranked using receipt date,
company-sent date, and a stable source-row hash.

One record per Complaint ID is retained.

### Reconciliation

Source = Non-domain + Domain candidates

Domain candidates = Rejected + Duplicates + Curated

### Outputs

- Curated complaint-level Parquet
- Rejected records
- Duplicate records
- Suspicious records
- Monthly aggregates
- Issue aggregates
- Company aggregates
- State aggregates
- Submission-channel aggregates
- Response aggregates
- JSON quality report

### Execution

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/process_credit_cards.py
```

### Validation

```powershell
python tests/validate_processed.py
```

### Upload to MinIO

```powershell
python processing/upload_processed.py
```

### Limitations

Historical classification is based on documented
product and sub-product rules.

The dataset is not representative of all consumers.

Receipt-to-company lag is not resolution time.

Suspicious records are retained with flags unless
they violate mandatory identifier or received-date
requirements.

### Processing Results and Data Quality

The Spark processing pipeline transforms the complete historical CFPB dataset into a curated Credit Cards dataset.

The processing quality report records:

- **Historical source records:** 18,699,649
- **Domain candidate records:** 541,933
- **Non-domain records:** 18,157,716
- **Rejected records:** 0
- **Duplicate records:** 0
- **Final curated records:** 541,933
- **Suspicious records:** 1,162
- **Reconciliation status:** Passed

The reconciliation rules are:

`Source = Non-domain + Domain candidates`

`Domain candidates = Rejected + Duplicates + Curated`

Both reconciliation rules were successfully validated:

`18,699,649 = 18,157,716 + 541,933`

`541,933 = 0 + 0 + 541,933`

The processing pipeline retained 541,933 valid, unique credit card complaints after applying the domain classification, validation, and deduplication rules.

A total of 1,162 records were flagged as suspicious but retained in the curated dataset for further analysis. These records are included in the final curated count.

The processed records, analytical aggregates, and quality report are preserved in MinIO after successful upload.

The pipeline generates the completion message `CREDIT_CARD_PROCESSING_SUCCESS` when processing finishes successfully.

## MongoDB Integration

### Objective

Store curated CFPB Credit Cards complaints and
precomputed analytical aggregates in MongoDB.

### Source

The MongoDB loader reads the historical Parquet
output produced by Apache Spark.

Source run ID:
ede9a58571874947b68f1f81859d2a70

Historical curated complaints: 541,933. (It was an earlier checkpoint)

Incremental complaints inserted: 17.

Current validated MongoDB total: 541,950 unique complaints.

### Database

Database name: credit_cards_complaints

Collections:

- complaints
- monthly_trends
- issue_statistics
- company_statistics
- state_statistics
- channel_statistics
- response_statistics

### Complaint Storage

Each curated complaint is stored as a MongoDB
document.

The CFPB Complaint ID is stored as the document
\_id, enforcing unique complaint identity.

The loader uses PyArrow to read Parquet files in
batches and PyMongo bulk upserts to load records.

Repeated historical loads do not create duplicate
complaint IDs.

### Indexing

Complaint indexes support filtering by:

- Received date
- Year-month
- Company
- State
- Issue
- Company and received date

Aggregate collections use unique indexes on
their grouping keys.

### Analytics

The implemented analytical queries cover:

1. Monthly complaint trends
2. Most frequent issues
3. Company complaint counts
4. Submission channels
5. Response outcomes and timeliness

Geographic comparisons are also supported.

### Validation

The historical MongoDB loading phase was validated against 541,933 curated complaints.

Following incremental ingestion, the complete database contains 541,950 unique complaints.

All six analytical aggregate collections were refreshed and validated against the complete database total of 541,950.

The historical validation script is intended for the original historical load, while the incremental pipeline and dashboard validations verify the combined dataset.

### Performance

MongoDB explain() is used to compare an indexed
query against a forced collection scan.

The benchmark records documents examined,
index keys examined, records returned, and
execution time.

### Execution

Install dependencies:

```powershell
python -m pip install -r requirements-database.txt
```

Test the connection:

```powershell
python database/mongo_connection.py
```

Create indexes:

```powershell
python database/create_indexes.py
```

Load MongoDB:

```powershell
python database/load_mongodb.py
```

Validate:

```powershell
python tests/validate_mongodb.py
```

Run analytics:

```powershell
python analytics/mongodb_queries.py
```

Benchmark indexes:

```powershell
python analytics/index_benchmark.py
```

### Limitations

Complaint counts are not normalized by company
customer base or transaction volume.

MongoDB aggregate collections are initially generated from the historical dataset and subsequently refreshed using the complete complaint collection after incremental updates. Phase 6 implements idempotent incremental merging and validated aggregate refresh procedures.

## Incremental CFPB Data Pipeline — Phase 6

### Overview

The incremental pipeline extends the historical CFPB ingestion and processing system by collecting additional credit card complaints, preserving raw data in MinIO, processing records with Apache Spark, and merging validated complaints into MongoDB.

The pipeline uses Complaint ID as the unique business identifier to prevent duplicate insertion.

Phase 6 is implemented through six components: incremental extraction, raw storage, Spark processing, MongoDB merging, aggregate refresh, and orchestration.

### Incremental Data Source

The incremental ingestion process uses the CFPB Consumer Complaint Database search API with CSV output.

Endpoint:

`https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/`

The extraction supports the following CFPB product categories:

- `Credit card`
- `Credit card or prepaid card`

The second category is filtered using the approved sub-product rules in `config/credit_card_rules.json` to exclude prepaid-only complaints.

The API's CSV response was observed to ignore the tested `size` and `frm` pagination parameters. Therefore, the implemented extraction uses individual date and product requests rather than relying on offset pagination.

This approach does not guarantee capture of complaints published after their original received date. A two-day rolling lookback strategy is implemented through the incremental window controller. Previously processed dates are refreshed to capture complaints published after their original received date.

### Phase 6A — Incremental Extraction

Implementation:

`ingestion/incremental_ingestion.py`

The extraction script:

1. Accepts a target received date and product category.
2. Retrieves CFPB complaints in CSV format.
3. Validates the returned columns and requested date.
4. Calculates the record count and SHA-256 checksum.
5. Saves the original CSV and JSON manifest.
6. Assigns a unique run ID for traceability.

Example commands:

```powershell
python ingestion/incremental_ingestion.py --date 2026-11-13 --product "Credit card"

python ingestion/incremental_ingestion.py --date 2026-11-13 --product "Credit card or prepaid card"
```

Validated extraction results for November 13, 2026:

| Product category            | Records |
| --------------------------- | ------: |
| Credit card                 |      17 |
| Credit card or prepaid card |       0 |
| **Total**                   |  **17** |

The zero-record extraction is preserved as a validated header-only CSV and manifest.

Successful extraction marker:

`INCREMENTAL_EXTRACTION_SUCCESS`

### Phase 6B — MinIO Incremental Storage

Implementation:

`ingestion/upload_incremental.py`

The uploader preserves incremental CSV files and manifests in the `banking-complaints` MinIO bucket.

Storage convention:

```text
banking-complaints/
└── raw/
    └── cfpb/
        └── incremental/
            └── ingest_date=YYYY-MM-DD/
                └── product=<product-slug>/
                    └── run_id=<unique-run-id>/
                        ├── complaints.csv
                        └── manifest.json
```

The uploader verifies object sizes and records the MinIO object paths in the manifest.

Execution:

```powershell
python ingestion/upload_incremental.py --date 2026-11-13
```

Validated results:

- Two extraction runs uploaded.
- Seventeen source complaints represented.
- CSV and manifest uploads verified.

Success marker:

`MINIO_INCREMENTAL_UPLOAD_SUCCESS`

### Phase 6C — Incremental Spark Processing

Implementation:

`processing/process_incremental.py`

Apache Spark reads the validated incremental CSV files and applies the existing credit card classification, cleaning, validation, and deduplication rules.

The processor:

1. Validates the source manifests and CSV checksums.
2. Requires one validated extraction for each supported product category.
3. Filters records according to the credit card domain rules.
4. Normalizes fields and complaint dates.
5. Validates complaint identifiers.
6. Deduplicates records within the incremental batch.
7. Derives analytical fields.
8. Produces curated, rejected, duplicate, and suspicious-record Parquet outputs.
9. Generates a JSON quality report.

The target date is supplied through the `INCREMENTAL_DATE` environment variable.

Example execution:

```powershell
docker compose --profile processing exec -T -e INCREMENTAL_DATE=2026-11-13 spark /opt/spark/bin/spark-submit /workspace/processing/process_incremental.py
```

Validated processing results:

| Metric                | Value |
| --------------------- | ----: |
| Source records        |    17 |
| Domain candidates     |    17 |
| Curated complaints    |    17 |
| Rejected complaints   |     0 |
| Duplicate complaints  |     0 |
| Suspicious complaints |     0 |
| Reconciliation passed |   Yes |

Success marker:

`INCREMENTAL_PROCESSING_SUCCESS`

### Phase 6D — Idempotent MongoDB Merge

Implementation:

`database/merge_incremental.py`

The incremental merge uses Complaint ID as the MongoDB document identifier.

The merge supports:

- Identification of new complaints.
- Detection of changed existing complaints.
- Preservation of unchanged complaints.
- Insert and update operations without duplicate document creation.
- Dry-run preview before applying database changes.
- UTC-normalized datetime comparisons.
- JSON execution reports and complaint-count validation.

Preview:

```powershell
python database/merge_incremental.py --date 2026-11-13
```

Apply:

```powershell
python database/merge_incremental.py --date 2026-11-13 --apply
```

The first successful incremental merge inserted 17 new complaints.

Historical curated complaints: **541,933**

Incremental complaints inserted: **17**

Total MongoDB complaints: **541,950**

A subsequent idempotency test produced:

| Metric                |  Result |
| --------------------- | ------: |
| New complaints        |       0 |
| Changed complaints    |       0 |
| Unchanged complaints  |      17 |
| Inserted documents    |       0 |
| Modified documents    |       0 |
| Final complaint count | 541,950 |

This confirms that rerunning the same validated batch does not create duplicate records or unnecessary updates.

Success marker:

`INCREMENTAL_MONGODB_MERGE_SUCCESS`

### Phase 6E — Analytical Aggregate Refresh

Implementation:

`database/refresh_aggregates.py`

The aggregate refresh recalculates analytical summaries from the complete MongoDB complaint collection.

The process stages and validates replacement collections, creates backups of existing aggregates, and replaces the live collections after validation.

The six collection replacements occur sequentially rather than in a single atomic transaction. Operational recovery procedures remain an area for improvement.

Preview:

```powershell
python database/refresh_aggregates.py
```

Apply:

```powershell
python database/refresh_aggregates.py --apply
```

Validated aggregate results:

| Collection          | Groups | Complaint count sum |
| ------------------- | -----: | ------------------: |
| monthly_trends      |    180 |             541,950 |
| issue_statistics    |    101 |             541,950 |
| company_statistics  |  1,301 |             541,950 |
| state_statistics    |     64 |             541,950 |
| channel_statistics  |      6 |             541,950 |
| response_statistics |     14 |             541,950 |

All six aggregate totals reconcile with the complete complaint collection.

Success markers:

`AGGREGATE_REFRESH_SUCCESS`

`ALL_SIX_AGGREGATES_VALIDATED`

### Phase 6F — Single-Command Pipeline Orchestration

Implementation:

`scripts/run_incremental_pipeline.py`

The orchestrator coordinates the incremental workflow from extraction through database validation.

Its main responsibilities include:

1. Inspecting existing extraction manifests.
2. Reusing existing validated runs when available.
3. Extracting both product categories for dates without existing runs.
4. Uploading raw data and manifests to MinIO.
5. Checking Docker services.
6. Running incremental Apache Spark processing.
7. Validating the Spark quality report.
8. Previewing and applying the MongoDB merge.
9. Refreshing aggregates when required.
10. Validating complaint totals and analytical aggregate reconciliation.
11. Saving an execution report.

The orchestrator prevents simultaneous apply runs through a local lock file. This lock is intended for orchestrated runs and does not prevent independent manual scripts from running.

#### Prerequisites

Activate the Python virtual environment and start the infrastructure:

```powershell
.\.venv\Scripts\Activate.ps1

docker compose --profile processing up -d

docker compose --profile processing ps
```

#### Preview Mode

```powershell
python scripts/run_incremental_pipeline.py --date 2026-11-13
```

Preview mode inspects the existing data and displays the planned execution steps without modifying MongoDB.

Success marker:

`PIPELINE_PREVIEW_SUCCESS`

#### Apply Mode

```powershell
python scripts/run_incremental_pipeline.py --date 2026-11-13 --apply
```

Apply mode executes the incremental processing workflow.

The validated November 13 rerun reused the existing extraction batches, uploaded the raw artifacts, processed 17 records with Spark, and confirmed that no new MongoDB changes were required.

The orchestrator correctly skipped aggregate rebuilding because the collections were already synchronized.

#### Validated Integration Test

Execution date: November 14, 2026.

Target CFPB received date: November 13, 2026.

| Validation metric               |  Result |
| ------------------------------- | ------: |
| Existing extraction runs        |       2 |
| Source records                  |      17 |
| Spark curated records           |      17 |
| MongoDB complaints before       | 541,950 |
| Newly inserted complaints       |       0 |
| Modified complaints             |       0 |
| MongoDB complaints after        | 541,950 |
| Aggregate collections validated |       6 |
| Aggregate reconciliation        |  Passed |
| Pipeline execution status       | Success |

Success marker:

`INCREMENTAL_PIPELINE_SUCCESS`

Execution reports are saved under:

`logs/incremental_pipeline/`

The successful test demonstrates orchestration, source reuse, processing consistency, MongoDB idempotency, and aggregate reconciliation.

### Operational Limitations and Future Improvements

The incremental pipeline now supports scheduled daily execution, a two-day rolling lookback, and refreshes of previously processed dates to capture late-arriving complaints.

The pipeline also includes quality-gate validation, checkpoint management, snapshot-selection recovery, and idempotent MongoDB upserts.

Remaining operational limitations include:

- Automatic execution depends on the Windows computer and required Docker services being available.
- The first unattended Windows Task Scheduler execution has not yet been verified.
- Aggregate collection replacements are sequential rather than a single atomic transaction.
- Additional monitoring and recovery automation would improve production reliability.

The pipeline has successfully processed real incremental data through November 16, 2026.

### Phase 6 Completion Summary

The historical pipeline produced **541,933** curated credit card complaints.

The incremental pipeline added **17** new complaints.

The MongoDB database now contains **541,950** unique credit card complaints.

All six analytical collections reconcile to this total.

The November 13 incremental batch was successfully rerun through the Phase 6F orchestrator without inserting duplicate complaints or modifying unchanged documents.

**Phase 6F integration validation: Passed.**

## Phase 7 — Interactive Streamlit Dashboard

### Overview

An interactive Streamlit dashboard was implemented to visualize and explore the curated credit-card complaints stored in MongoDB.

The dashboard provides six analytical sections:

1. **Overview:** Key complaint metrics, historical trends, top issues, and companies.
2. **Monthly Trends:** Monthly complaint volumes and historical trends.
3. **Issues & Companies:** Analysis of complaint issues and financial companies.
4. **Geography:** Geographic distribution of complaints across U.S. states.
5. **Responses & Channels:** Submission channels, company responses, and timeliness classifications.
6. **Complaint Explorer:** Paginated complaint records and CSV export.

### Interactive Filters

The dashboard supports filtering by complaint received date, company, state, issue, and submission channel.

### Execution

Start the MongoDB infrastructure:

```powershell
docker compose up -d
```

Activate the Python virtual environment:

```powershell
.\.venv\Scripts\Activate.ps1
```

Launch the dashboard:

```powershell
streamlit run dashboard/app.py
```

The dashboard is available locally at:

`http://localhost:8501`

### Performance

The dashboard uses MongoDB queries and a five-minute analytics cache.

The Complaint Explorer supports pagination with 25 records per page. CSV exports are limited to the first 10,000 matching complaints.

### Validation

The following functional tests were successfully completed:

- Company filtering updates complaint counts and charts.
- State filtering updates geographic and issue analysis.
- Date-range filtering updates monthly complaint trends.
- CSV export produces complaint records matching the selected filters.

The dashboard displays 541,950 unique credit-card complaints, including 17 incrementally inserted records.

**Phase 7 validation: Passed.**

### Limitations

CFPB complaint counts do not establish whether allegations are true or provide company complaint rates adjusted for customer base.

Recent reporting periods may be incomplete because of publication delays and ingestion timing.

---

## Phase 8 — Final Technical Validation and Reproducibility

### Automated Daily Incremental Ingestion

The platform supports automated daily incremental ingestion using Windows Task Scheduler.

Configuration:

- **Task name:** `BankingComplaintsIncremental`
- **Schedule:** Daily at 8:00 PM, local Windows time
- **Entry point:** `scripts/scheduled_incremental.py`
- **Window controller:** `scripts/run_incremental_window.py`
- **Maximum processing window:** 7 days
- **Late-arrival lookback:** 2 days
- **Checkpoint:** `logs/incremental_pipeline/watermark.json`

The controller processes new dates and refreshes overlapping dates to capture late-arriving complaints. The checkpoint advances only after successful processing of each new date.

The scheduled task is enabled. Its first unattended execution remains to be verified.

Automatic execution requires the Windows computer to be running and the Docker services to be available. A completely shut-down computer cannot execute the task.

Inspect the scheduled task:

```powershell
Get-ScheduledTask -TaskName "BankingComplaintsIncremental"
Get-ScheduledTaskInfo -TaskName "BankingComplaintsIncremental"
```

Preview the incremental processing window without modifying data:

```powershell
python scripts/run_incremental_window.py --through 2026-11-16 --max-days 7
```

The preview completed successfully with `WINDOW_PREVIEW_SUCCESS`.

### Development Sample

A reproducible development sample can be generated from the curated MongoDB collection.

```powershell
python scripts/create_development_sample.py --limit 1000
```

The script generates:

`data/samples/credit_card_complaints_sample.csv`

The sample contains selected analytical fields and excludes complaint narratives. The generated CSV is excluded from Git.

Validation completed successfully with 1,000 exported records.

### Python Dependencies

Python dependencies are separated by component and pinned to the tested versions.

Install them using:

```powershell
python -m pip install -r requirements-ingestion.txt
python -m pip install -r requirements-database.txt
python -m pip install -r requirements-dashboard.txt
```

Dependency consistency was verified using:

```powershell
python -m pip check
```

Result: `No broken requirements found.`

### Quality-Gate and Recovery Testing

The incremental pipeline includes validation of Spark quality reports before MongoDB write operations.

An intentionally invalid Spark quality report was tested. The test confirmed that:

- Invalid quality results were rejected.
- MongoDB write stages were not reached.
- The previous snapshot selection was restored.
- A failure report was generated.

Test evidence is preserved under:

`docs/evidence/phase8/`

### Latest Verified Analytical State

As of November 17, 2026:

- **MongoDB complaints:** 542,071
- **Analytical aggregate collections:** 6
- **Aggregate reconciliation:** Passed
- **Latest successfully processed date:** November 16, 2026
- **Incremental window execution:** Passed
- **Quality-gate failure simulation:** Passed
- **Development sample generation:** Passed
- **Scheduled task configuration:** Enabled; first unattended execution pending verification

The complaint count represents the validated state at the time of testing. It may change following subsequent incremental ingestion runs.

### Verified Automated Execution — November 17, 2026

The first unattended Windows Task Scheduler execution completed successfully on November 17, 2026, at 8:00 PM local time.

- Scheduled task: `BankingComplaintsIncremental`
- Task result: `0` (success)
- Pipeline status: `INCREMENTAL_PIPELINE_SUCCESS`
- Window status: `INCREMENTAL_WINDOW_SUCCESS`
- Latest processed date: November 16, 2026
- MongoDB complaints: 542,071
- Aggregate reconciliation: Passed for all six collections
- Next scheduled execution: November 18, 2026, at 8:00 PM

The execution processed 27 existing complaints without inserting duplicates or modifying unchanged records. Since the aggregate collections were already synchronized, the pipeline correctly skipped unnecessary aggregate rebuilding.

The Streamlit dashboard also includes a data freshness and availability indicator, displaying the latest complaint received date and current MongoDB record count.

## Final Technical Validation — November 20, 2026

The Banking Complaints Data Platform successfully completed its final automated technical validation.

### Validated Database State

- **MongoDB database:** `credit_cards_complaints`
- **Total unique credit card complaints:** 542,213
- **Analytical aggregate collections:** 6
- **Aggregate reconciliation:** Passed for all six collections
- **Historical curated complaints:** 541,933
- **Incremental quality reports validated:** 8

All six analytical aggregate collections reconcile with the complete MongoDB complaint collection.

### Complete Automated Validation

The project validation suite can be executed from the project root using:

```powershell
python tests/run_all_validations.py
```

The validation suite includes:

1. Quality-gate unit tests
2. Incremental collector tests
3. Incremental count-completeness tests
4. Incremental MongoDB merge tests
5. Processed-data validation
6. MongoDB validation
7. Dashboard validation
8. Spark transformation tests
9. Incremental idempotency tests
10. Watermark recovery tests
11. Pipeline lock tests

**Final result: 11/11 validation groups passed.**

Completion marker: `PROJECT_VALIDATION_SUCCESS`

### Incremental Count-Completeness Protection

The CFPB incremental collector verifies the expected API record count against the downloaded CSV record count before accepting an extraction.

Automated tests verify:

- Matching record counts are accepted.
- Mismatched counts are rejected.
- Valid zero-record responses are accepted.
- Invalid or inexact count responses are rejected.

These safeguards reduce the risk of silently accepting incomplete incremental exports.

### End-to-End and Dashboard Testing

A controlled synthetic end-to-end test verified Spark transformation, rejected-record handling, deduplication, MongoDB integration, aggregate reconciliation, and repeat processing without duplicate insertions.

The Streamlit application also passed six smoke-test checks.

### Final Technical Status

The historical ingestion pipeline, scheduled incremental ingestion, raw storage, Spark processing, MongoDB serving layer, analytical aggregates, Streamlit dashboard, and automated validation framework have been implemented and successfully tested.

The remaining work concerns final documentation, presentation, demonstration preparation, and verification of detailed assessment requirements.
