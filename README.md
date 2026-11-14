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
- Implement scheduled incremental API ingestion.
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

### Upcoming Implementation

- Load curated credit card complaints and analytical aggregates into MongoDB.
- Create MongoDB indexes and implement analytical queries.
- Implement scheduled incremental CFPB API ingestion.
- Integrate incremental records into the processing pipeline.
- Build the interactive Streamlit dashboard.
- Complete automated testing, documentation, and recovery procedures.
- Prepare the final project report and demonstration.

## Project Status

- Phase 1: Environment and GitHub repository initialization — Completed.
- Phase 2: Docker infrastructure (MongoDB and MinIO) — Completed.
- Phase 3: Historical CFPB ingestion and MinIO raw storage — Completed.
- Phase 4A: Apache Spark setup and historical data inspection — Completed.
- Phase 4B: Credit card filtering, cleaning, deduplication, and data quality — Completed.
- Phase 5: MongoDB loading and analytical queries — Completed.
- Phase 6: Incremental CFPB API ingestion — Upcoming.
- Phase 7: Streamlit dashboard — Upcoming.
- Phase 8: Testing, documentation, and final demonstration — Upcoming.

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

The complete historical dataset is preserved during ingestion. Filtering for credit card complaints will be performed later during Apache Spark processing.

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

The final curated record count will be calculated during the transformation stage.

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

The processing pipeline will preserve the original historical data in MinIO.

Spark transformations will operate on the extracted historical CSV without modifying the raw source.

The pipeline will report input counts, domain-filtered counts, rejected records, duplicate records, and final curated records.

The receipt-to-company lag represents the time between complaint receipt and transmission to the company. It must not be interpreted as complaint resolution time.

### Technical Documentation

Additional Spark processing details, configuration settings, transformation plans, and validation procedures are documented in:

`docs/spark_processing.md`

### Current Processing Status

Apache Spark installation, Docker integration, smoke testing, schema inspection, and historical product analysis have been completed successfully.

The Phase 4B processing pipeline implements Credit Cards domain filtering, data cleaning, validation, deduplication, analytical aggregation, and Parquet export.

The processing results are checked using a JSON quality report and reconciliation rules. Curated data and quality artifacts are uploaded to MinIO for downstream processing.

The next phase focuses on MongoDB integration, including complaint-level storage, analytical collections, indexes, and aggregation queries.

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

Expected curated complaints: 541,933.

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

The historical complaint collection must contain
541,933 documents for the source run.

Each analytical aggregate collection must sum to
the same total.

The validation script checks complaint counts,
aggregate totals, and required indexes.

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

MongoDB aggregate collections represent the
historical snapshot loaded in this phase.

Incremental updates and aggregate refresh
procedures will be implemented in Phase 6.
