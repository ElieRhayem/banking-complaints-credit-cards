import argparse
import json
import os
import subprocess
import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database

PRODUCTS = [
    "Credit card",
    "Credit card or prepaid card",
]

AGGREGATES = [
    "monthly_trends",
    "issue_statistics",
    "company_statistics",
    "state_statistics",
    "channel_statistics",
    "response_statistics",
]

LOG_ROOT = ROOT / "logs" / "incremental_pipeline"
LOG_ROOT.mkdir(parents=True, exist_ok=True)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def aggregate_sum(collection):
    result = list(collection.aggregate([
        {
            "$group": {
                "_id": None,
                "total": {"$sum": "$complaint_count"},
            }
        }
    ]))
    return result[0]["total"] if result else 0


def inspect_database():
    client, db = get_database()
    try:
        total = db["complaints"].count_documents({})
        sums = {
            name: aggregate_sum(db[name])
            for name in AGGREGATES
        }
        return {
            "database": db.name,
            "complaints": total,
            "aggregate_sums": sums,
            "aggregates_synchronized": all(
                value == total for value in sums.values()
            ),
        }
    finally:
        client.close()


def inspect_manifests(target_date):
    directory = (
        ROOT / "data" / "incremental"
        / f"ingest_date={target_date}"
    )

    selection_path = directory / "selected_runs.json"

    if not selection_path.exists():
        manifests = sorted(directory.glob("run_id=*/manifest.json"))

        if not manifests:
            return {}

        raise RuntimeError(
            "Existing extraction runs have no selected_runs.json. "
            "Create and validate a selection before continuing."
        )

    selection = json.loads(
        selection_path.read_text(encoding="utf-8")
    )

    if selection.get("date") != target_date:
        raise RuntimeError("Snapshot selection date mismatch")

    selected = selection.get("selected_runs", {})

    if not isinstance(selected, dict) or set(selected) != set(PRODUCTS):
        raise RuntimeError(
            "Exactly one selected run is required for each product"
        )

    products = {}

    for product in PRODUCTS:
        run_id = selected[product]

        if (
            not isinstance(run_id, str)
            or not run_id
            or "/" in run_id
            or "\\\\" in run_id
        ):
            raise RuntimeError(f"Invalid run ID for {product}")

        manifest_path = (
            directory / f"run_id={run_id}" / "manifest.json"
        )

        if not manifest_path.is_file():
            raise RuntimeError(
                f"Selected manifest missing: {manifest_path}"
            )

        manifest = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )

        if (
            manifest.get("run_id") != run_id
            or manifest.get("requested_date") != target_date
            or manifest.get("requested_product") != product
            or manifest.get("status") != "extracted_and_validated"
        ):
            raise RuntimeError(
                f"Invalid selected manifest: {manifest_path}"
            )

        products[product] = {
            "path": str(manifest_path),
            "run_id": run_id,
            "records": manifest["record_count"],
            "uploaded": manifest.get("minio_uploaded", False),
        }

    return products



def validate_new_runs(target_date, previous_run_ids):
    import hashlib

    directory = (
        ROOT / "data" / "incremental"
        / f"ingest_date={target_date}"
    )

    manifests = sorted(directory.glob("run_id=*/manifest.json"))
    new_paths = [
        path for path in manifests
        if path.parent.name.removeprefix("run_id=")
        not in previous_run_ids
    ]

    if len(new_paths) != len(PRODUCTS):
        raise RuntimeError(
            f"Expected {len(PRODUCTS)} new runs, "
            f"found {len(new_paths)}"
        )

    selected = {}

    for path in new_paths:
        manifest = json.loads(path.read_text(encoding="utf-8"))
        run_id = path.parent.name.removeprefix("run_id=")
        product = manifest.get("requested_product")

        if (
            product not in PRODUCTS
            or product in selected
            or manifest.get("run_id") != run_id
            or manifest.get("requested_date") != target_date
            or manifest.get("status") != "extracted_and_validated"
        ):
            raise RuntimeError(f"Invalid new manifest: {path}")

        csv_path = path.parent / "complaints.csv"

        if not csv_path.is_file():
            raise RuntimeError(f"Missing extracted CSV: {csv_path}")

        content = csv_path.read_bytes()

        if hashlib.sha256(content).hexdigest() != manifest.get("csv_sha256"):
            raise RuntimeError(f"CSV checksum mismatch: {csv_path}")

        if len(content) != manifest.get("csv_size_bytes"):
            raise RuntimeError(f"CSV size mismatch: {csv_path}")

        selected[product] = run_id

    if set(selected) != set(PRODUCTS):
        raise RuntimeError("New extraction pair is incomplete")

    return selected



def extract_refresh_pair(target_date, python, report):
    directory = (
        ROOT / "data" / "incremental"
        / f"ingest_date={target_date}"
    )

    previous_run_ids = {
        path.parent.name.removeprefix("run_id=")
        for path in directory.glob("run_id=*/manifest.json")
    }

    for product in PRODUCTS:
        run_command(
            f"Refresh extraction: {product}",
            [
                python,
                "ingestion/incremental_ingestion.py",
                "--date", target_date,
                "--product", product,
            ],
            report,
        )

    selected = validate_new_runs(
        target_date,
        previous_run_ids,
    )

    report["refreshed_runs"] = selected

    print("\nBoth refreshed product snapshots validated:")
    for product in PRODUCTS:
        print(f"  {product}: {selected[product]}")

    return selected


def write_selection_atomic(target_date, selected):
    directory = (
        ROOT / "data" / "incremental"
        / f"ingest_date={target_date}"
    )

    if set(selected) != set(PRODUCTS):
        raise RuntimeError("Incomplete snapshot selection")

    directory.mkdir(parents=True, exist_ok=True)

    destination = directory / "selected_runs.json"
    temporary = directory / (
        f".selected_runs.{uuid.uuid4().hex}.tmp"
    )

    payload = {
        "date": target_date,
        "selected_runs": selected,
    }

    try:
        temporary.write_text(
            json.dumps(payload, indent=2),
            encoding="utf-8",
        )
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)



def read_selection(target_date):
    path = (
        ROOT / "data" / "incremental"
        / f"ingest_date={target_date}"
        / "selected_runs.json"
    )

    if not path.exists():
        return None

    selection = json.loads(path.read_text(encoding="utf-8"))

    if selection.get("date") != target_date:
        raise RuntimeError("Selection date mismatch")

    selected = selection.get("selected_runs", {})

    if not isinstance(selected, dict) or set(selected) != set(PRODUCTS):
        raise RuntimeError("Invalid existing snapshot selection")

    return dict(selected)


def restore_selection(target_date, previous_selection):
    directory = (
        ROOT / "data" / "incremental"
        / f"ingest_date={target_date}"
    )
    destination = directory / "selected_runs.json"

    if previous_selection is None:
        destination.unlink(missing_ok=True)
    else:
        write_selection_atomic(target_date, previous_selection)


def run_command(label, command, report, env=None):
    print(f"\n=== {label} ===", flush=True)
    print("Command:", " ".join(command), flush=True)

    started = utc_now()

    result = subprocess.run(
        command,
        cwd=str(ROOT),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        errors="replace",
        check=False,
    )

    output = result.stdout or ""
    print(output, flush=True)

    report["steps"].append({
        "name": label,
        "command": command,
        "started_at_utc": started,
        "finished_at_utc": utc_now(),
        "return_code": result.returncode,
    })

    if result.returncode != 0:
        raise RuntimeError(
            f"{label} failed with exit code {result.returncode}"
        )

    return output


def save_report(report, report_path):
    report_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--date",
        required=True,
        help="CFPB received date in YYYY-MM-DD format",
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Execute the workflow; default is preview",
    )

    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Request fresh CFPB extraction for an existing date",
    )

    args = parser.parse_args()

    target_date = date.fromisoformat(args.date)

    if target_date > datetime.now(timezone.utc).date():
        raise ValueError("Future dates are not allowed")

    run_id = uuid.uuid4().hex[:12]
    report_path = LOG_ROOT / (
        f"pipeline_{target_date.isoformat()}_{run_id}.json"
    )

    report = {
        "pipeline_run_id": run_id,
        "target_date": target_date.isoformat(),
        "mode": "apply" if args.apply else "preview",
        "started_at_utc": utc_now(),
        "status": "started",
        "steps": [],
    }

    # Avoid simultaneous orchestrated runs.
    lock_path = LOG_ROOT / "pipeline.lock"
    lock_fd = None

    previous_selection = None
    selection_switched = False
    mongo_write_started = False

    try:
        if args.apply:
            lock_fd = os.open(
                str(lock_path),
                os.O_CREAT | os.O_EXCL | os.O_WRONLY,
            )
            os.write(lock_fd, run_id.encode("utf-8"))

        before = inspect_database()

        if args.refresh:
            # Only a missing selection may be bypassed during refresh.
            # Malformed selections and invalid manifests must fail closed.
            selection_path = (
                ROOT / "data" / "incremental"
                / f"ingest_date={args.date}"
                / "selected_runs.json"
            )

            if not selection_path.exists():
                print(
                    "No previous snapshot selection found. "
                    "Refresh will create a new validated pair."
                )
                products = {}
            else:
                products = inspect_manifests(args.date)
        else:
            products = inspect_manifests(args.date)

        report["database_before"] = before
        report["existing_products"] = products

        print("\n=== PHASE 6F PIPELINE ===")
        print("Date:", args.date)
        print("Mode:", report["mode"])
        print("Database complaints:", before["complaints"])
        print(
            "Aggregates synchronized:",
            before["aggregates_synchronized"]
        )

        print("\nExisting extraction runs:")
        for product in PRODUCTS:
            info = products.get(product)
            if info:
                print(
                    f"  {product}: {info['records']} records, "
                    f"uploaded={info['uploaded']}"
                )
            else:
                print(f"  {product}: not found")

        if products and len(products) != len(PRODUCTS):
            raise RuntimeError(
                "Only one product extraction exists. "
                "Resolve the incomplete extraction before proceeding."
            )

        if not args.apply:
            print("\nPlanned actions:")

            if args.refresh:
                print("1. Refresh both CFPB product categories")
                print("   Preserve existing raw snapshots")
                print("   Validate and select the new extraction pair")
            elif not products:
                print("1. Extract both CFPB product categories")
            else:
                print("1. Reuse existing extraction runs")

            print("2. Upload/verify incremental MinIO objects")
            print("3. Execute Spark incremental processing")
            print("4. Preview MongoDB merge")
            print("5. Apply MongoDB merge")
            print("6. Refresh aggregates if necessary")
            print("7. Validate database reconciliation")

            print("\nMongoDB modified: No")
            print("PIPELINE_PREVIEW_SUCCESS")

            report["status"] = "preview_success"
            return

        python = sys.executable

        # Fresh extraction for overlapping dates.
        if args.refresh:
            previous_selection = read_selection(args.date)

            refreshed_selection = extract_refresh_pair(
                args.date,
                python,
                report,
            )

            write_selection_atomic(
                args.date,
                refreshed_selection,
            )

            selection_switched = True
            report["selection_switched"] = True

        elif not products:
            # Initial extraction for a previously unseen date.
            refreshed_selection = extract_refresh_pair(
                args.date,
                python,
                report,
            )

            write_selection_atomic(
                args.date,
                refreshed_selection,
            )

            selection_switched = True
            report["selection_switched"] = True

        products = inspect_manifests(args.date)

        if set(products) != set(PRODUCTS):
            raise RuntimeError(
                "Both product extractions are required"
            )

        run_command(
            "Upload incremental data to MinIO",
            [
                python,
                "ingestion/upload_incremental.py",
                "--date", args.date,
            ],
            report,
        )

        products = inspect_manifests(args.date)

        if not all(
            products[p]["uploaded"] for p in PRODUCTS
        ):
            raise RuntimeError(
                "Not all product runs were uploaded to MinIO"
            )

        run_command(
            "Check Docker services",
            [
                "docker", "compose",
                "--profile", "processing",
                "ps", "--status", "running",
            ],
            report,
        )

        spark_command = [
            "docker", "compose",
            "--profile", "processing",
            "exec", "-T",
            "-e", f"INCREMENTAL_DATE={args.date}",
            "spark",
            "/opt/spark/bin/spark-submit",
            "/workspace/processing/process_incremental.py",
        ]

        spark_started_at = datetime.now(timezone.utc)

        run_command(
            "Spark incremental processing",
            spark_command,
            report,
        )

        quality_path = (
            ROOT / "data" / "incremental_processed"
            / f"ingest_date={args.date}"
            / "quality_report.json"
        )

        if not quality_path.is_file():
            raise RuntimeError("Spark quality report missing")

        quality = json.loads(
            quality_path.read_text(encoding="utf-8")
        )

        if (
            not quality.get("reconciliation_passed")
            or quality.get("requested_date") != args.date
        ):
            raise RuntimeError("Spark quality validation failed")

        # Ensure Spark processed exactly the selected extraction runs.
        expected_run_ids = {
            products[p]["run_id"] for p in PRODUCTS
        }

        actual_run_ids = quality.get("source_run_ids")

        if (
            not isinstance(actual_run_ids, list)
            or len(actual_run_ids) != len(PRODUCTS)
            or len(set(actual_run_ids)) != len(PRODUCTS)
            or set(actual_run_ids) != expected_run_ids
        ):
            raise RuntimeError(
                "Spark quality report does not match "
                "the selected extraction snapshot"
            )

        # Reject stale quality reports from earlier Spark executions.
        completed_at = quality.get("completed_at_utc")

        if not isinstance(completed_at, str):
            raise RuntimeError(
                "Spark quality report has no completion timestamp"
            )

        try:
            completed_at_dt = datetime.fromisoformat(
                completed_at.replace("Z", "+00:00")
            )
        except ValueError as exc:
            raise RuntimeError(
                "Invalid Spark quality report completion timestamp"
            ) from exc

        if (
            completed_at_dt.tzinfo is None
            or completed_at_dt < spark_started_at
        ):
            raise RuntimeError(
                "Spark quality report is stale or has an "
                "invalid timezone"
            )

        report["spark_quality"] = quality
        report["snapshot_consistency_passed"] = True
        report["spark_report_freshness_passed"] = True

        preview_output = run_command(
            "Preview MongoDB merge",
            [
                python,
                "database/merge_incremental.py",
                "--date", args.date,
            ],
            report,
        )

        if "INCREMENTAL_MERGE_DRY_RUN_SUCCESS" not in preview_output:
            raise RuntimeError("MongoDB merge preview not confirmed")

        # From this point, MongoDB writes may occur.
        mongo_write_started = True
        report["mongo_write_started"] = True

        run_command(
            "Apply MongoDB merge",
            [
                python,
                "database/merge_incremental.py",
                "--date", args.date,
                "--apply",
            ],
            report,
        )

        merge_path = (
            ROOT / "data" / "incremental_processed"
            / f"ingest_date={args.date}"
            / "mongodb_merge_report.json"
        )

        if not merge_path.is_file():
            raise RuntimeError("MongoDB merge report missing")

        merge = json.loads(
            merge_path.read_text(encoding="utf-8")
        )

        if not merge.get("complaint_validation_passed"):
            raise RuntimeError("MongoDB merge validation failed")

        report["mongodb_merge"] = merge

        current = inspect_database()

        needs_refresh = (
            merge["inserted"] > 0
            or merge["modified"] > 0
            or not current["aggregates_synchronized"]
        )

        if needs_refresh:
            run_command(
                "Refresh analytical aggregates",
                [
                    python,
                    "database/refresh_aggregates.py",
                    "--apply",
                ],
                report,
            )
        else:
            print(
                "\nAggregates already synchronized; "
                "no complaint changes detected. "
                "Skipping aggregate refresh."
            )

        after = inspect_database()
        report["database_after"] = after

        if not after["aggregates_synchronized"]:
            raise RuntimeError(
                "Final aggregate reconciliation failed"
            )

        if after["complaints"] < before["complaints"]:
            raise RuntimeError(
                "Complaint count unexpectedly decreased"
            )

        if after["complaints"] != (
            before["complaints"] + merge["inserted"]
        ):
            raise RuntimeError(
                "Final complaint count does not match inserts"
            )

        report["status"] = "success"

        print("\n=== FINAL PIPELINE VALIDATION ===")
        print("Complaints before:", before["complaints"])
        print("Complaints after:", after["complaints"])
        print("New complaints:", merge["inserted"])
        print("Modified complaints:", merge["modified"])

        for name, total in after["aggregate_sums"].items():
            print(f"{name}: {total}")

        print("\nINCREMENTAL_PIPELINE_SUCCESS")

    except Exception as exc:
        report["status"] = "failed"
        report["error"] = str(exc)

        if selection_switched:
            if not mongo_write_started:
                try:
                    restore_selection(
                        args.date,
                        previous_selection,
                    )
                    report["selection_restored"] = True
                    print(
                        "Previous snapshot selection restored."
                    )
                except Exception as restore_exc:
                    report["status"] = "recovery_required"
                    report["selection_restore_error"] = str(
                        restore_exc
                    )
                    print(
                        "WARNING: Snapshot selection restoration failed:",
                        restore_exc,
                    )
            else:
                report["status"] = "recovery_required"
                report["selection_restored"] = False
                print(
                    "WARNING: MongoDB writes may have started. "
                    "Manual reconciliation is required."
                )

        print(f"\nINCREMENTAL_PIPELINE_FAILED: {exc}")
        raise

    finally:
        report["finished_at_utc"] = utc_now()
        save_report(report, report_path)
        print("\nExecution report:", report_path)

        if lock_fd is not None:
            os.close(lock_fd)
            lock_path.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
