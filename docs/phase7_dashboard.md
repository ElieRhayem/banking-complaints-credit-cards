# Phase 7 — Streamlit Analytics Dashboard

## Objective

Provide an interactive, read-only analytics interface for CFPB credit-card complaints stored in MongoDB.

## Technology Stack

- Python
- Streamlit
- Plotly
- Pandas
- MongoDB

## Dashboard Sections

1. Overview — complaint counts, summary charts, and data completeness
2. Monthly Trends — monthly and yearly complaint volumes
3. Issues & Companies — issue, sub-issue, and company analysis
4. Geography — U.S. state distribution
5. Responses & Channels — submission channels, company responses, response timeliness, and receipt-to-referral intervals

## Interactive Features

- Date-range filtering
- Company filtering
- State filtering
- Issue filtering
- Submission-channel filtering
- Manual cache refresh
- Data freshness and pipeline execution indicators
- Aggregated analytical charts and tables

## Running the Dashboard

From the project root:

    docker compose up -d mongodb minio
    python -m streamlit run dashboard/app.py

Local URL:

    http://localhost:8501

## Validation

Run:

    python tests/validate_dashboard.py

Expected:

    DASHBOARD_VALIDATION_SUCCESS

## Important Notes

- The dashboard uses read-only MongoDB queries.
- Complaint counts represent submitted complaints, not verified misconduct.
- The most recent month may contain incomplete data.
- Company rankings are not adjusted for customer-base size.
- The dashboard caches analytics results for five minutes.

## Evidence

Screenshots and validation results are stored in:

    docs/evidence/phase7/

## Status

The dashboard implements five analytical sections using aggregated complaint data.

Complaint Explorer and complaint-level CSV export were removed to align with Section 8 of the project requirements, which specifies presenting aggregate results rather than individual complaint records.

Final Streamlit runtime verification completed successfully on November 23, 2026. The dashboard displays all five analytical sections without Complaint Explorer. The complete automated validation suite passed all 11 groups, ending with `PROJECT_VALIDATION_SUCCESS`.
