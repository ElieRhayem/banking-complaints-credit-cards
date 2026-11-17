# Operations Runbook — Banking Complaints Data Platform (Credit Cards)

## 1. Scope and prerequisites
Windows 11, WSL2, Docker Desktop, Docker Compose, Python virtual environment, internet access for CFPB API requests and a local `.env` with MongoDB/MinIO credentials. Run commands from the project root in PowerShell. Never commit `.env` or raw source datasets.

The platform includes MongoDB (`mongodb`), MinIO (`minio`), and Spark (`spark`, Compose `processing` profile). MongoDB stores curated complaints and six aggregates; MinIO preserves raw inputs and manifests; Spark transforms and validates data; Streamlit queries MongoDB.

## 2. First-time setup
```powershell
Copy-Item .env.example .env
# Edit .env to replace placeholder credentials; do not share the resulting file.
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-ingestion.txt
python -m pip install -r requirements-database.txt
python -m pip install -r requirements-dashboard.txt
python -m pip check
docker compose config --quiet
docker compose --profile processing up -d
docker compose --profile processing ps
```
For historical data processing, follow the full-load commands in `README.md` and `docs/spark_processing.md`. A fresh clone **does not contain** the CFPB historical ZIP, MinIO objects, MongoDB volume contents, local logs or watermark.

## 3. Start, stop and inspect
```powershell
docker compose --profile processing up -d
docker compose --profile processing ps
docker compose logs --tail=50 mongodb
docker compose logs --tail=50 minio
docker compose logs --tail=50 spark
```
Start the dashboard in a separate terminal:
```powershell
.\.venv\Scripts\Activate.ps1
streamlit run dashboard/app.py
```
Dashboard: `http://localhost:8501`; MinIO API: `http://localhost:9000`; MinIO console: `http://localhost:9001`; MongoDB: `localhost:27017` with `admin` authentication database.

Stop containers without deleting volumes:
```powershell
docker compose --profile processing down
```
**Never use `docker compose down -v` during normal operation:** it deletes named persistent volumes. Normal `down` and `up` do not replace backup procedures.

## 4. Historical load and validation
The official full CFPB ZIP can be placed at `data/downloads/complaints.csv.zip`; `ingestion/historical_ingestion.py` otherwise supports an official download. Historical ingestion stores the ZIP, extracted CSV and a manifest with record counts and checksums in MinIO.
```powershell
python ingestion/historical_ingestion.py
docker compose --profile processing exec -T spark /opt/spark/bin/spark-submit /workspace/processing/process_credit_cards.py
python tests/validate_processed.py
python processing/upload_processed.py
python database/create_indexes.py
python database/load_mongodb.py
python tests/validate_mongodb.py
```
**Caution:** The historical Spark job and MongoDB loader reference a particular historical run ID. Verify the selected run's paths before rerunning a full load; it is not necessary for a routine daily update. Repeated historical processing can be expensive and should not be used to test scheduling.

## 5. Incremental pipeline
Preview a single date (no database modifications):
```powershell
python scripts/run_incremental_pipeline.py --date 2026-11-13
```
Apply a single date (writes to the platform):
```powershell
python scripts/run_incremental_pipeline.py --date 2026-11-13 --apply
```
Preview the date window without writes:
```powershell
python scripts/run_incremental_window.py --through 2026-11-16 --max-days 7
```
Apply the window **only when intentionally processing data**:
```powershell
python scripts/run_incremental_window.py --through 2026-11-16 --max-days 7 --apply
```
The window controller uses `logs/incremental_pipeline/watermark.json`, a two-day overlap, a seven-day maximum, and `--refresh` for previously processed dates. The watermark advances after successful processing of a new date. Source CSV requests are date/product bounded rather than truly paginated; large-window export limitations remain.

## 6. Daily scheduled execution (Windows Task Scheduler)
Task name: `BankingComplaintsIncremental`; configured for **8:00 PM local Windows time**. Entry point: `scripts/scheduled_incremental.py`, which calls `scripts/run_incremental_window.py --through <yesterday UTC> --max-days 7 --apply`. The task definition is Windows-local and **not** reproduced merely by cloning this repository. It must be configured on a new machine using the correct absolute project path and virtual-environment Python interpreter.

The computer must be awake, Docker Desktop and the three services running, and network available. `StartWhenAvailable=True` can allow a missed run after startup but does not turn on a powered-off laptop. `MultipleInstances=IgnoreNew` avoids starting a second scheduled instance.

After the scheduled time, check:
```powershell
Get-ScheduledTask -TaskName 'BankingComplaintsIncremental' | Format-List TaskName,State
Get-ScheduledTaskInfo -TaskName 'BankingComplaintsIncremental' | Format-List LastRunTime,LastTaskResult,NextRunTime
Get-ChildItem logs/scheduled -Filter '*.log' | Sort-Object LastWriteTime -Descending | Select-Object -First 1 | Get-Content -Tail 50
Get-Content logs/incremental_pipeline/watermark.json
docker compose --profile processing ps
```
Success evidence: a completed run with `LastTaskResult : 0` and `INCREMENTAL_WINDOW_SUCCESS` in its latest log. `LastTaskResult : 0` alone does not establish database correctness; inspect logs and reconciliation. The first unattended run was **not yet verified** when this runbook was prepared.

## 7. Quality, analytics and sample
```powershell
python -m compileall -q analytics database ingestion processing scripts tests
python -m scripts.test_quality_gate
python -m pip check
python analytics/final_findings.py
python analytics/additional_metrics.py
python scripts/create_development_sample.py --limit 1000
```
The negative quality-gate test deliberately causes `INCREMENTAL_PIPELINE_FAILED`; the test passes only if the invalid report is rejected, the prior selection is restored, MongoDB writes are not reached and `QUALITY_GATE_TEST_SUCCESS` appears. The sample CSV is written under `data/samples/` and excluded from Git. Confirm the selected CSV fields are populated before sharing a sample.

Evidence: `docs/evidence/` and local `logs/`. Complaint totals may change after successful updates; the last previously validated count was **542,071** on November 17, 2026.

## 8. Troubleshooting and recovery
| Symptom | Checks / safe response |
|---|---|
| Docker engine unavailable | Start Docker Desktop; `docker info`; `docker compose --profile processing up -d` |
| MongoDB unhealthy | `docker compose logs --tail=100 mongodb`; verify `.env` credentials, localhost port and health status; preserve volumes |
| MinIO unavailable | `docker compose logs --tail=100 minio`; verify ports 9000/9001 and bucket; do not delete volumes |
| Spark job fails | Inspect pipeline log and Spark container logs; confirm `spark` is running and mounted project paths exist |
| CFPB API timeout/rate issue | Inspect extraction logs and run reports; retry after connectivity recovers, keeping bounded request windows |
| Incremental quality gate fails | Do **not** force a MongoDB merge; inspect quality report and source manifest, correct the cause and rerun the same date |
| Task Scheduler reports failure | Inspect `LastTaskResult`, latest `logs/scheduled/*.log`, virtual-env Python path, working directory, Docker availability and internet |
| Watermark is stale | Inspect the failed day and logs; rerun via the controller after fixing the cause. Do not manually advance the watermark |
| Aggregate totals disagree | Investigate complaint collection and refresh reports; only use `python database/refresh_aggregates.py --apply` after confirming the source collection and understanding the non-atomic replacement risk |
| Dashboard cannot connect | Check MongoDB status, `.env`, Python packages and Streamlit terminal output |

Snapshot selection is restored on tested quality-gate failure paths. The six aggregate replacements are sequential rather than atomic, so partial refresh failures need inspection before recovery. Do not delete checkpoints or MinIO raw data to conceal a failed run.

## 9. Reset, backup and data safety
A safe application restart is `docker compose --profile processing down` followed by `docker compose --profile processing up -d`; this preserves named volumes. A **destructive reset** requires explicit intent and backups; `docker compose down -v` removes the local MongoDB/MinIO volumes and is not part of ordinary testing. Preserve manifests, quality reports, index benchmarks, run logs and dated incremental evidence before any destructive maintenance.

Do not expose credentials, full CFPB raw exports or complaint-level personal fields in Git. Record-level dashboard exports should be reviewed for privacy before classroom distribution.

## 10. Operational status and limits
Previously validated: historical ingestion, Spark processing, MongoDB loading and six aggregates, Streamlit dashboard, incremental window through 2026-11-16, 1,000-row sample export, and intentional quality-gate failure handling. Scheduling is configured and enabled; **unattended execution requires a separate successful run log**. Production limitations include local-machine uptime, mutable MinIO image tag, date-bounded rather than true paginated CSV extraction, and non-atomic aggregate replacement.
