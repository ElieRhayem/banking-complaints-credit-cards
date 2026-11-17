# Data Dictionary — Credit Cards Curated Data

## Source and transformation policy
Source: CFPB Consumer Complaint Database full CSV ZIP and date-scoped CSV API responses. Historical Spark schema is explicitly defined as 15 nullable strings before cleaning (`processing/process_credit_cards.py`). Field names below reflect the repository's processing and MongoDB code; actual optional-field completeness varies by record. This dictionary describes semantics, **not** a claim that every field is populated.

## Source columns
| Raw column (normalized name) | Meaning | Handling |
|---|---|---|
| `date_received` | CFPB complaint receipt date | Parsed into `received_date`; invalid mandatory date is rejected |
| `product` | Financial product classification | Credit Cards domain filter |
| `sub_product` | Sub-product classification | Mixed credit/prepaid category accepted only for approved sub-products |
| `issue` | Complaint issue category | Trimmed; missingness flagged |
| `sub_issue` | More specific issue | Trimmed; may be missing |
| `company_public_response` | Public response category, if provided | Optional categorical field |
| `company` | Named responding company | Used in company summaries; counts are not quality rankings |
| `state` | Consumer's reported state/territory | Geographic grouping; missing or invalid values need qualified interpretation |
| `zip_code` | Published postal-code value, potentially suppressed | Do not expose in public sample or record explorer |
| `tags` | Published consumer segment tags | Optional; avoid identifying individuals |
| `submitted_via` | Submission channel | Channel aggregation |
| `date_sent_to_company` | Date sent to company | Parsed into `sent_date` |
| `company_response_to_consumer` | Company response classification | Response aggregation |
| `timely_response` | Source yes/no timeliness field | Normalized to `timely_response_normalized` |
| `complaint_id` | CFPB complaint identifier | Required numeric-looking ID; deduplication and MongoDB identity |

## Derived and operational fields
| Field | Type / representation | Definition and caution |
|---|---|---|
| `received_date` | Spark date; BSON datetime on MongoDB load | Parsed receipt date, used for filters and trends |
| `sent_date` | Spark date; BSON datetime on MongoDB load | Parsed date sent to company, nullable |
| `product_normalized` | string | Normalized product for domain rules |
| `sub_product_normalized` | string | Normalized sub-product for domain rules |
| `complaint_id_clean` | string | Trimmed ID used during validation |
| `year` | integer | Calendar year of `received_date` |
| `month` | integer | Calendar month (1–12) of `received_date` |
| `year_month` | string `YYYY-MM` | Monthly aggregation and dashboard filtering |
| `receipt_to_company_days` | integer or null | Difference between `sent_date` and `received_date` only when date relationship is valid; **not resolution time** |
| `timely_response_normalized` | `Yes`, `No`, `Unknown` | Normalized source timeliness indicator; does not measure satisfaction |
| `suspicious_date_flag` | boolean | Flags inconsistent or future sent dates |
| `unknown_timeliness_flag` | boolean | Flags unknown/unrecognized timeliness value |
| `missing_issue_flag` | boolean | Flags missing issue |
| `_id` | string in MongoDB | Complaint ID; MongoDB's unique document key |
| `source_run_id` | string where present | Run lineage field populated during load |

The historical Spark job may retain additional original source columns in curated output. See `processing/process_credit_cards.py` for the authoritative transformation logic and `database/load_mongodb.py` for BSON conversion.

## Collections and aggregation grain
| Collection | Grain / grouping key | Metric |
|---|---|---|
| `complaints` | One document per unique complaint ID | Complaint-level analytical record |
| `monthly_trends` | `year_month` | `complaint_count` |
| `issue_statistics` | `issue`, `sub_issue` | `complaint_count` |
| `company_statistics` | `company` | `complaint_count` |
| `state_statistics` | `state` | `complaint_count` |
| `channel_statistics` | `submitted_via` | `complaint_count` |
| `response_statistics` | `company_response_to_consumer`, `timely_response_normalized` | `complaint_count` |

MongoDB `_id` uniqueness and named indexes are defined in `database/create_indexes.py`. The six aggregate-count sums are expected to equal the complaint collection count after a successful refresh.

## Quality and privacy notes
- Required: valid, non-null complaint ID and parsable receipt date; accepted product/sub-product combination.
- Optional: issue, sub-issue, company response, state and other categorical fields can be missing; do not silently infer values.
- `zip_code`, `tags` and record-level data should not be included in publicly distributed development samples.
- The CFPB dataset is not a representative survey; totals cannot establish company quality or causal effects.
- Latest partial months are subject to reporting and publication delays.
- Historical quality results: 18,699,649 source records; 541,933 curated Credit Cards records; 1,162 suspicious records retained; reconciliation passed. The later validated MongoDB total was 542,071 as of November 17, 2026; this is a time-specific snapshot, not a fixed invariant.
