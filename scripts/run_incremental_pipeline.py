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

    manifests = sorted(directory.glob("run_id=*/manifest.json"))
    products = {}

    for path in manifests:
        manifest = json.loads(path.read_text(encoding="utf-8"))

        if manifest.get("requested_date") != target_date:
            raise RuntimeError(f"Manifest date mismatch: {path}")

        if manifest.get("status") != "extracted_and_validated":
            raise RuntimeError(f"Invalid manifest status: {path}")

        product = manifest.get("requested_product")

        if product not in PRODUCTS:
            raise RuntimeError(f"Unexpected product: {product}")

        if product in products:
            raise RuntimeError(
                f"Multiple runs found for {product}. "
                "Do not automatically select between them."
            )

        products[product] = {
            "path": str(path),
            "run_id": manifest["run_id"],
            "records": manifest["record_count"],
            "uploaded": manifest.get("minio_uploaded", False),
        }

    return products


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

    try:
        if args.apply:
            lock_fd = os.open(
                str(lock_path),
                os.O_CREAT | os.O_EXCL | os.O_WRONLY,
            )
            os.write(lock_fd, run_id.encode("utf-8"))

        before = inspect_database()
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

            if not products:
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

        # Extraction is performed only if no runs exist
        # for the requested date.
        if not products:
            for product in PRODUCTS:
                run_command(
                    f"Extract {product}",
                    [
                        python,
                        "ingestion/incremental_ingestion.py",
                        "--date", args.date,
                        "--product", product,
                    ],
                    report,
                )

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

        report["spark_quality"] = quality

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
