# Apache Spark Processing

## Purpose

Process the complete CFPB historical complaints dataset
and produce a curated Credit Cards dataset.

## Processing Environment

- Apache Spark 3.5.5
- Docker Compose processing service
- Local Spark execution
- Four Spark worker threads for initial testing
- Three GiB Spark driver heap for initial testing

## Historical Input

Source: CFPB Consumer Complaint Database

Ingestion run:
ede9a58571874947b68f1f81859d2a70

Historical source rows: 18,699,649

Input columns: 15

Raw files are preserved in MinIO. Initial Spark
processing uses the extracted local copy of the
same historical archive.

## Planned Transformations

1. Identify Credit Cards domain records.
2. Standardize column names and text fields.
3. Parse and validate complaint dates.
4. Normalize response and timeliness fields.
5. Deduplicate by Complaint ID.
6. Derive year, month, and reporting periods.
7. Calculate receipt-to-company lag.
8. Separate invalid or suspicious records.
9. Export curated Parquet datasets.
10. Generate reconciliation and quality reports.

## Data Quality Principles

- Never silently drop invalid records.
- Report input, filtered, rejected, and output counts.
- Preserve original source files.
- Use deterministic deduplication rules.
- Do not interpret receipt-to-company lag as
  complaint resolution duration.
- Document classification assumptions and exclusions.

## Initial Validation

Run the Spark smoke test:

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/spark_smoke_test.py
```

Inspect historical product values:

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /workspace/processing/inspect_historical.py
```
