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

### Prerequisites

- Windows 11
- Docker Desktop with WSL 2
- Docker Compose
- Git
- Python
- MongoDB Compass (optional)

### Local Infrastructure Setup

#### Configuration

Create a local environment file:

```powershell
Copy-Item .env.example .env
```

Replace placeholder passwords with strong local credentials.

Do not commit `.env` to GitHub.

#### Start Infrastructure

```powershell
docker compose config --quiet
docker compose pull
docker compose up -d
docker compose ps
```

#### Service Access

MongoDB:

- Host: localhost
- Port: 27017
- Authentication database: admin

MinIO:

- API: http://localhost:9000
- Console: http://localhost:9001

#### View Logs

```powershell
docker compose logs --tail=50 mongodb
docker compose logs --tail=50 minio
```

#### Stop Infrastructure

```powershell
docker compose down
```

Named volumes preserve persistent data.

Do not use `docker compose down -v` unless
intentionally resetting all local service data.

#### Project Data Bucket

MinIO bucket: `banking-complaints`

Raw historical and incremental files will be
stored in dated object-storage partitions.

### Upcoming Implementation

- Historical CFPB ingestion
- Incremental API ingestion
- Spark processing and data quality
- MongoDB loading and analytics
- Streamlit dashboard
- Automated testing and recovery procedures

## Project Status

- Phase 1: Environment and project initialization: Completed.
- Phase 2: Docker infrastructure and historical ingestion: In progress.

## Academic Context

Master's Degree in Artificial Intelligence
Course: Big Data Frameworks
Project: Banking Complaints Data Platform
Domain: Credit Cards
