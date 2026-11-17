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

1. Overview — complaint counts and summary charts
2. Monthly Trends — historical complaint volumes
3. Issues & Companies — complaint rankings
4. Geography — U.S. state distribution
5. Responses & Channels — submission methods and company responses
6. Complaint Explorer — paginated complaint records and CSV export

## Interactive Features

- Date-range filtering
- Company filtering
- State filtering
- Issue filtering
- Submission-channel filtering
- CSV export (maximum 10,000 records)
- Manual cache refresh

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

Core dashboard implementation and manual interaction tests completed.
Automated validation is required before final sign-off.
