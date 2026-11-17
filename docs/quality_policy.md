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

Repeated processing of the same records must not create duplicate complaint documents.

The validated incremental run inserted 17 complaints, increasing the MongoDB total from 541,933 to 541,950.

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

## 9. Further Verification

The isolated unit tests demonstrate expected validation behavior but do not directly test the production Spark quality gate.

Production-code negative testing, field-level completeness evidence, and state-code validity checks should be verified separately.
