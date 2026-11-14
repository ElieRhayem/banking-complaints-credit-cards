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

- Implement Spark transformations for the Credit Cards domain.
- Validate dates, categorical fields, and complaint identifiers.
- Deduplicate complaints using Complaint ID.
- Generate curated Parquet datasets and data-quality reports.
- Load curated records and aggregates into MongoDB.
- Implement scheduled incremental CFPB API ingestion.
- Build the interactive Streamlit dashboard.
- Complete automated testing, documentation, and recovery procedures.

## Project Status

- Phase 1: Environment and GitHub repository initialization — Completed.
- Phase 2: Docker infrastructure (MongoDB and MinIO) — Completed.
- Phase 3: Historical CFPB ingestion and MinIO raw storage — Completed.
- Phase 4A: Apache Spark setup and historical data inspection — Completed.
- Phase 4B: Credit card filtering, cleaning, deduplication, and data quality — Upcoming.
- Phase 5: MongoDB loading and analytical queries — Upcoming.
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

The dataset will be filtered, cleaned, and validated during the Apache Spark processing stage.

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

Credit card filtering, data cleaning, deduplication, quality checks, and analytical transformations will be implemented in the Apache Spark processing stage.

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

### Planned Data Transformations

The next processing stage will implement:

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

The complete cleaning, deduplication, quality-validation, and Parquet-export pipeline is scheduled for Phase 4B.
