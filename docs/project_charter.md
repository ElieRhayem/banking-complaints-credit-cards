# Project Charter

## Project

Banking Complaints Data Platform: Credit Cards

## Course

020IABDM2: Big Data Frameworks

## Domain

Credit Cards

## Target Audience

Public-interest financial oversight analysts
and financial service operations managers.

## Problem

Public consumer complaint records are large,
historical, continuously updated, and require
reliable processing before analysis.

## Objective

Build a reproducible platform that collects,
preserves, validates, transforms, stores, and
visualises CFPB credit card complaints.

## Analytical Questions

1. How do complaint volumes change over time?
2. Which issues and sub-issues are most frequent?
3. How have submission channels changed?
4. How do response categories and timeliness vary?
5. How do patterns differ across states and companies?

## Data Source

CFPB Consumer Complaint Database

## Technical Architecture

Python ingestion -> MinIO -> Spark -> MongoDB
-> Streamlit

Orchestration: Docker Compose

## Success Criteria

- Historical and incremental ingestion work.
- Raw source data is preserved.
- Spark produces validated curated data.
- Complaint IDs remain unique.
- MongoDB supports analytical queries.
- Dashboard contains at least four views.
- Automated tests verify critical behaviour.
- A repeated run does not duplicate records.
- Documentation supports reproducible execution.

## Constraints

- Use the approved Credit Cards domain.
- No NLP or sentiment analysis.
- No unsupported fraud or causality claims.
- Do not commit full datasets or secrets.
- Preserve source provenance and limitations.

## Status

Core platform implemented and validated. Final operational verification and submission preparation are in progress.
