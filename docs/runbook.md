# Operations Runbook — Banking Complaints Data Platform

## 1. Overview

This runbook documents the operational procedures for starting, stopping, monitoring, and troubleshooting the Banking Complaints Data Platform.

**Selected domain:** Credit Cards  
**Course:** Big Data Frameworks (020IABDM2)  
**Environment:** Windows 11, Docker Desktop, WSL 2

The platform uses Docker Compose to manage its services.

During the initial infrastructure setup, two services are configured:

- **MongoDB:** Stores curated credit card complaint records and analytical aggregates.
- **MinIO:** Preserves raw CFPB datasets, API responses, and ingestion manifests.

Additional services and procedures will be documented as the project progresses.

## 2. Prerequisites

Before starting the platform, ensure that:

- Docker Desktop is installed and running.
- WSL 2 is enabled.
- Docker Compose is available.
- The project repository is available locally.
- The `.env` file exists and contains valid MongoDB and MinIO credentials.

All commands below must be executed from the project root directory using PowerShell.

## 3. Starting the Infrastructure

Open PowerShell or the VS Code terminal in the project directory.

Validate the Docker Compose configuration:

```powershell
docker compose config --quiet
```

Start the services:

```powershell
docker compose up -d
```

Check the container status:

```powershell
docker compose ps
```

Expected result: MongoDB and MinIO are running, with MongoDB reporting a healthy status after initialization.

## 4. Accessing the Services

### 4.1 MongoDB

MongoDB is accessible locally using:

- Host: `localhost`
- Port: `27017`
- Authentication database: `admin`

Open MongoDB Compass and connect using the credentials configured in `.env`.

The project database is named `credit_cards_complaints`.

The database and collections will be populated during later implementation phases.

### 4.2 MinIO

MinIO provides object storage for the platform.

- API endpoint: http://localhost:9000
- Web console: http://localhost:9001

Open the MinIO Console in a browser and sign in using the credentials configured in `.env`.

The project bucket is named `banking-complaints`.

This bucket will contain historical source files, incremental API responses, manifests, and other pipeline artifacts.

## 5. Monitoring the Services

Check container status:

```powershell
docker compose ps
```

View MongoDB logs:

```powershell
docker compose logs --tail=50 mongodb
```

View MinIO logs:

```powershell
docker compose logs --tail=50 minio
```

Monitor resource usage:

```powershell
docker stats
```

These commands help identify container failures, startup errors, and resource consumption.

## 6. Stopping and Restarting

Stop the services without deleting their persistent data:

```powershell
docker compose down
```

Restart the infrastructure:

```powershell
docker compose up -d
```

Restart an individual service:

```powershell
docker compose restart mongodb
```

Or:

```powershell
docker compose restart minio
```

Docker named volumes preserve data across normal container restarts and `docker compose down`.

**Warning:** Do not execute `docker compose down -v` unless intentionally deleting the project's persistent volumes and their stored data.

## 7. Troubleshooting

### 7.1 Docker Desktop Is Not Running

**Problem:** Docker commands cannot connect to the Docker Engine.

**Solution:**

1. Open Docker Desktop.
2. Wait until the Docker Engine starts.
3. Run `docker info` to verify connectivity.
4. Retry `docker compose up -d`.

### 7.2 MongoDB Connection Failure

**Problem:** MongoDB Compass cannot connect.

**Solution:**

1. Verify that the MongoDB container is running using `docker compose ps`.
2. Inspect the logs using `docker compose logs --tail=50 mongodb`.
3. Confirm the username and password in `.env`.
4. Confirm that the authentication database is `admin`.
5. Confirm that port `27017` is available.

### 7.3 MinIO Console Is Unavailable

**Problem:** The browser cannot access `http://localhost:9001`.

**Solution:**

1. Verify that the MinIO container is running.
2. Inspect the MinIO logs.
3. Confirm that port `9001` is available.
4. Restart the MinIO service if necessary.

### 7.4 Docker Image Download Failure

**Problem:** Docker reports an authorization, network, or image-not-found error.

**Solution:**

1. Check the image reference in `docker-compose.yml`.
2. Verify the Docker Desktop internet connection.
3. Retry `docker compose pull`.
4. If the error persists, investigate the image registry or select a verified compatible image.

Do not use unverified third-party images.

## 8. Data Persistence and Recovery

MongoDB and MinIO use Docker named volumes.

These volumes preserve stored data when containers are stopped, restarted, or recreated normally.

To recover from a container startup failure:

1. Inspect the container status and logs.
2. Identify the configuration or startup error.
3. Correct the issue without deleting persistent volumes.
4. Restart the affected service.
5. Verify that the service is operational.

Named volumes provide persistence but are not a substitute for backups. Backup and restoration procedures will be documented during later phases.

## 9. Future Operational Procedures

The runbook will be expanded to include:

- Historical CFPB dataset ingestion.
- Incremental API collection and scheduling.
- Spark processing execution.
- Data-quality validation and reconciliation.
- MongoDB loading and index management.
- Streamlit dashboard startup.
- Automated testing.
- End-to-end pipeline recovery.

## 10. Current Implementation Status

- Phase 1: Environment and repository initialization — Completed.
- Phase 2: MongoDB and MinIO infrastructure — In progress.
- Historical ingestion, Spark processing, MongoDB loading, and dashboard integration — Pending.
