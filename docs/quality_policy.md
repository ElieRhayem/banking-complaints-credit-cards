# Data Quality Policy

## 1. Purpose

This document defines the quality rules used by the Banking Complaints Data Platform for the Credit Cards domain.

The platform preserves original CFPB records and produces curated analytical records using Apache Spark.

## 2. Approved Domain

The following CFPB product values are included:

- Credit card
- Credit card or prepaid card

Other products are excluded from the credit-card analytical dataset.

## 3. Quality Rules

| Dimension               | Rule                                                               | Treatment                                                                  |
| ----------------------- | ------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| Uniqueness              | Complaint ID must be present and unique                            | Reject invalid IDs; deduplicate repeated IDs                               |
| Completeness            | Required fields must satisfy the processing schema                 | Reject records that fail mandatory validation; report optional missingness |
| Validity                | Dates must parse correctly                                         | Reject records with invalid mandatory dates                                |
| Product domain          | Product must belong to the approved credit-card domain             | Exclude other products                                                     |
| Categorical consistency | Normalize supported categorical values                             | Standardize where appropriate; flag suspicious values                      |
| Complaint ID validity   | Complaint ID must contain only numeric characters                  | Reject missing, empty, or nonnumeric IDs                                   |
| Received-date validity  | Received date must be between 2011-01-01 and the current date + 1  | Reject invalid, missing, or out-of-range dates                             |
| State-code validity     | State must match a recognized U.S. state, DC, or territory code    | Classify as valid, missing, or invalid; retain the complaint               |
| Timeliness              | Track source dates and ingestion timestamps                        | Report freshness and publication delays                                    |
| Integrity               | Reconcile source, excluded, rejected, duplicate and curated counts | Fail validation when reconciliation is inconsistent                        |

## 4. Acceptance Criteria

The following acceptance criteria are used for final validation:

- Complaint IDs must be non-null and unique in curated data.
- Historical source-to-curated reconciliation must pass.
- MongoDB complaint counts must reconcile with refreshed aggregate totals.
- Invalid mandatory dates must not be accepted as valid curated records.
- Suspicious records may be retained when they do not violate mandatory rejection rules.
- Optional missing values are reported rather than automatically rejected.

These criteria document the current validation expectations. They should not be presented as evidence that every rule was implemented or enforced before processing unless supported by the corresponding code and historical run logs.

## 5. Historical Processing Results

Historical source run ID:

ede9a58571874947b68f1f81859d2a70

| Metric                      |     Result |
| --------------------------- | ---------: |
| Source records              | 18,699,649 |
| Non-domain records          | 18,157,716 |
| Domain candidates           |    541,933 |
| Rejected records            |          0 |
| Duplicate records           |          0 |
| Curated records             |    541,933 |
| Suspicious records retained |      1,162 |

Historical reconciliation: PASSED.

## 6. Incremental Processing

Incremental data is processed using the approved credit-card domain and merged into MongoDB using Complaint ID.

Repeated processing of the same records must not create duplicate complaint documents. New complaints are inserted, changed complaints are updated, and unchanged complaints do not require additional writes.

The incremental processing pipeline uses the shared production rejection rules implemented in `processing/quality_checks.py`.

The latest complete validation on November 23, 2026 confirmed:

- Total MongoDB complaints: **542,213**
- Complaint ID uniqueness: **PASS**
- Required MongoDB indexes: **PASS**
- Product-category validation: **PASS**
- Received-date validation: **PASS**
- All six analytical aggregate reconciliations: **PASS**

Incremental idempotency, MongoDB merging, and watermark recovery tests also passed.

## 7. Known Limitations

- The historical CFPB dataset contains missing optional fields.
- Suspicious records are retained unless mandatory rejection conditions are violated.
- Incremental extraction uses a two-day rolling lookback window to refresh previously processed dates and capture late-published complaints.
- Some complaints may be published after their original received date.
- The latest month may be incomplete.
- Historical source quality does not imply that all submitted complaints are accurate or verified.

## 8. Evidence

- docs/evidence/quality_report.json
- docs/evidence/historical_ingestion_manifest.json
- docs/evidence/phase5/mongodb_load_report.json
- docs/evidence/phase7/dashboard_validation_report.json
- docs/evidence/phase8/quality_gate_tests.txt
- processing/quality_checks.py
- tests/test_production_quality_gate.py
- tests/test_spark_transformations.py
- tests/run_all_validations.py
- docs/evidence/e2e_validation_summary.md

## 9. Production Quality-Rule Verification

The platform includes shared production quality checks in `processing/quality_checks.py`, used by both historical and incremental Spark processing pipelines.

### 9.1 Mandatory Rejection Rules

The `add_rejection_reason()` function applies the following checks:

- Missing complaint IDs are rejected.
- Empty complaint IDs are rejected.
- Nonnumeric complaint IDs are rejected.
- Missing or invalid received dates are rejected.
- Received dates earlier than January 1, 2011 are rejected.
- Received dates more than one day in the future are rejected.
- Records satisfying these mandatory rules remain eligible for subsequent deduplication and curation.

The function was tested directly using eight synthetic Spark records.

**Result: 8/8 synthetic scenarios passed.**

### 9.2 State-Code Validity

The `add_state_quality_flag()` function classifies state codes into three categories:

- `valid`: recognized U.S. state, Washington, DC, or supported U.S. territory.
- `missing`: null, empty, or whitespace-only state value.
- `invalid`: nonempty state value not included in the approved state-code list.

State-code classification is non-destructive. An invalid or missing state code does not automatically reject an otherwise valid complaint.

The function was tested directly using sixteen synthetic Spark records, including lowercase values, surrounding whitespace, valid territories, invalid codes, and missing values.

**Result: 16/16 synthetic scenarios passed.**

### 9.3 Production Quality-Test Results

On November 23, 2026, the following verification results were obtained:

| Verification                        | Result       |
| ----------------------------------- | ------------ |
| Production rejection-rule scenarios | 8/8 passed   |
| State-code validation scenarios     | 16/16 passed |
| Spark transformation tests          | 9/9 passed   |
| Complete project validation groups  | 11/11 passed |

The complete validation runner reported `PROJECT_VALIDATION_SUCCESS`.

### 9.4 Historical Data and Verification Scope

The historical processing report confirms:

- Source records: 18,699,649
- Credit-card domain candidates: 541,933
- Rejected records: 0
- Duplicate records: 0
- Curated records: 541,933
- Suspicious records retained: 1,162

Historical reconciliation passed.

The production quality-rule tests use synthetic data and do not require reprocessing the historical dataset.

The `state_quality_status` classification has been integrated into the current processing code but has not been materialized in the existing historical Parquet files or MongoDB documents. Therefore, no historical counts of valid, missing, or invalid state codes are claimed from this new classification.

### 9.5 Field Completeness

The platform distinguishes mandatory fields from optional analytical fields.

Mandatory complaint ID and received-date validation is enforced by the production Spark quality gate.

Optional missing fields are retained where permitted. The dashboard includes completeness-related analytical indicators for fields such as state and sub-issue.

The current validation evidence confirms the implemented quality rules and reconciled aggregate counts. It does not establish a complete historical field-by-field missingness audit.
