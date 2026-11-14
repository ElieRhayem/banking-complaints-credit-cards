# Phase 5 — MongoDB Integration

## Objective

Store curated CFPB Credit Cards complaints and
precomputed analytical aggregates in MongoDB.

## Source

The MongoDB loader reads the historical Parquet
output produced by Apache Spark.

Source run ID:
ede9a58571874947b68f1f81859d2a70

Expected curated complaints: 541,933.

## Database

Database name: credit_cards_complaints

Collections:

- complaints
- monthly_trends
- issue_statistics
- company_statistics
- state_statistics
- channel_statistics
- response_statistics

## Complaint Storage

Each curated complaint is stored as a MongoDB
document.

The CFPB Complaint ID is stored as the document
\_id, enforcing unique complaint identity.

The loader uses PyArrow to read Parquet files in
batches and PyMongo bulk upserts to load records.

Repeated historical loads do not create duplicate
complaint IDs.

## Indexing

Complaint indexes support filtering by:

- Received date
- Year-month
- Company
- State
- Issue
- Company and received date

Aggregate collections use unique indexes on
their grouping keys.

## Analytics

The implemented analytical queries cover:

1. Monthly complaint trends
2. Most frequent issues
3. Company complaint counts
4. Submission channels
5. Response outcomes and timeliness

Geographic comparisons are also supported.

## Validation

The historical complaint collection must contain
541,933 documents for the source run.

Each analytical aggregate collection must sum to
the same total.

The validation script checks complaint counts,
aggregate totals, and required indexes.

## Performance

MongoDB explain() is used to compare an indexed
query against a forced collection scan.

The benchmark records documents examined,
index keys examined, records returned, and
execution time.

## Execution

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

## Limitations

Complaint counts are not normalized by company
customer base or transaction volume.

MongoDB aggregate collections represent the
historical snapshot loaded in this phase.

Incremental updates and aggregate refresh
procedures will be implemented in Phase 6.
