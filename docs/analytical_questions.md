
# Analytical Questions and Findings

## Evidence

Source: CFPB Consumer Complaint Database, Credit Cards domain.

Database: `credit_cards_complaints`

Snapshot date: 2026-11-23

Total curated complaints: 542,213

Reproducible evidence:

- `analytics/final_findings.py`
- `docs/evidence/phase8/analytical_findings.json`

All findings describe the complaint records represented in this platform, not the entire population of credit-card customers.

## Q1. How do complaint volumes change over time?

Annual complaint counts increased substantially over the historical period. The platform recorded 54,413 complaints in 2023, 75,989 in 2024, and 89,978 in 2025.

The 2026 count is 78,403 as of the November 23 snapshot. Because 2026 is incomplete, it should not be compared directly with completed calendar years.

Interpretation: The dataset shows increasing complaint volumes in recent completed years. These counts do not establish whether the underlying rate of complaints per customer increased.

## Q2. Which issues and sub-issues are most frequent?

The most frequent issue is "Problem with a purchase shown on your statement" with 116,571 complaints.

The most frequent available sub-issue is "Credit card company isn't resolving a dispute about a purchase on your statement" with 84,160 complaints.

Interpretation: Purchase-related disputes represent a major theme in the complaint records. Some complaints have no applicable or available sub-issue, so sub-issue rankings exclude unavailable values.

## Q3. How have submission channels changed?

Web submissions accounted for 69,852 of 75,989 complaints in 2024 (approximately 91.9%) and 83,902 of 89,978 complaints in 2025 (approximately 93.2%).

Across the full dataset, Web is the leading submission channel, with 458,085 complaints.

Interpretation: Web submissions increased in both absolute volume and share between 2024 and 2025. The results describe recorded submission channels, not overall consumer access to digital services.

## Q4. How do response categories and timeliness vary?

The leading company-response category is "Closed with explanation", with 359,180 complaints.

The normalized timeliness classification contains:

- Yes: 538,135
- No: 4,078
- Missing or invalid: 0

The timely-response rate is 99.25%, calculated as Yes / (Yes + No).

Interpretation: Most records are classified as timely. The response category and timeliness flag do not independently establish whether consumers were satisfied with the outcome.

Year-by-year response-category counts are available in the analytical JSON for further comparisons.

## Q5. How do patterns differ across states and companies?

California has the highest state complaint count, with 74,601 complaints, followed by Florida (51,069) and Texas (51,021).

Capital One Financial Corporation has the highest company complaint count, with 70,366 complaints, followed by Citibank, N.A. (68,894) and JPMorgan Chase & Co. (47,670).

Interpretation: Complaint volumes differ across states and companies. These are unadjusted counts and must not be interpreted as complaint rates, company performance rankings, or evidence of causality.

## General Limitations

- The data consists of CFPB complaint records and does not represent all credit-card transactions or customers.
- Complaint counts are not normalized by population, customer base, or transaction volume.
- Some fields, including sub-issues and states, can be unavailable.
- The latest calendar year may be incomplete.
- Response timeliness does not measure customer satisfaction.
- Findings reflect the database snapshot and may change after incremental ingestion.
- No causal, fraud-detection, or sentiment-analysis conclusions are claimed.
