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

Implementation in progress.

The completed README will include:

- Prerequisites
- Environment configuration
- Docker Compose setup
- Historical ingestion
- Incremental ingestion
- Spark processing
- MongoDB loading
- Dashboard execution
- Testing and recovery procedures

## Project Status

Phase 1: Environment and project initialization.

## Academic Context

Master's Degree in Artificial Intelligence
Course: Big Data Frameworks
Project: Banking Complaints Data Platform
Domain: Credit Cards
