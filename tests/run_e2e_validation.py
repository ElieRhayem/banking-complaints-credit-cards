
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATE = "2026-10-01"
TEST_DATABASE = "credit_cards_e2e_test"

INPUT = ROOT / "data" / "incremental" / f"ingest_date={DATE}"
OUTPUT = ROOT / "data" / "incremental_processed" / f"ingest_date={DATE}"

REPORT_PATHS = [
    ROOT / "logs" / "aggregate_refresh_report.json",
    ROOT / "logs" / "dashboard_validation_report.json",
]

AGGREGATES = [
    "monthly_trends",
    "issue_statistics",
    "company_statistics",
    "state_statistics",
    "channel_statistics",
    "response_statistics",
]

EXPECTED_IDS = {"990000001", "990000002", "990000003"}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(command, env):
    print("\nCOMMAND:", " ".join(command), flush=True)

    subprocess.run(
        command,
        cwd=ROOT,
        env=env,
        check=True,
    )


def read_json(path):
    require(path.is_file(), f"Missing file: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def verify_fixture():
    print("\n=== VERIFY E2E FIXTURE ===", flush=True)

    selection = read_json(INPUT / "selected_runs.json")

    require(selection["date"] == DATE, "Fixture date mismatch")
    require(
        selection.get("test_only") is True,
        "Fixture is not marked test-only",
    )

    expected_products = {
        "Credit card",
        "Credit card or prepaid card",
    }

    selected = selection["selected_runs"]

    require(
        set(selected) == expected_products,
        "Unexpected fixture products",
    )

    total = 0

    for product, run_id in selected.items():
        require(
            run_id in {"e2e_sample_1", "e2e_sample_2"},
            "Unexpected fixture run ID",
        )

        folder = INPUT / f"run_id={run_id}"
        manifest = read_json(folder / "manifest.json")
        csv_path = folder / "complaints.csv"

        require(csv_path.is_file(), f"Missing CSV: {csv_path}")
        require(manifest.get("test_only") is True, "Unsafe manifest")
        require(manifest["requested_date"] == DATE, "Date mismatch")
        require(
            manifest["requested_product"] == product,
            "Product mismatch",
        )
        require(manifest["run_id"] == run_id, "Run ID mismatch")

        digest = hashlib.sha256(csv_path.read_bytes()).hexdigest()

        require(
            digest == manifest["csv_sha256"],
            "Fixture checksum mismatch",
        )

        require(
            manifest["record_count"] == 3,
            "Unexpected fixture record count",
        )

        total += manifest["record_count"]

    require(total == 6, "Expected exactly six source records")
    print("E2E_FIXTURE_VALIDATION_SUCCESS")


def verify_quality():
    print("\n=== VERIFY SPARK QUALITY ===", flush=True)

    quality = read_json(OUTPUT / "quality_report.json")

    expected = {
        "source_count": 6,
        "non_domain_count": 0,
        "domain_candidate_count": 6,
        "rejected_count": 2,
        "duplicate_count": 1,
        "curated_count": 3,
    }

    for field, value in expected.items():
        actual = quality.get(field)
        require(
            actual == value,
            f"{field}: expected {value}, got {actual}",
        )
        print(f"{field}: {actual} - PASS")

    require(
        quality.get("requested_date") == DATE,
        "Quality report date mismatch",
    )
    require(
        quality.get("reconciliation_passed") is True,
        "Spark reconciliation failed",
    )

    for folder in ("curated", "rejected", "duplicates", "suspicious"):
        require(
            (OUTPUT / folder).is_dir(),
            f"Missing Parquet directory: {folder}",
        )

    print("E2E_SPARK_QUALITY_SUCCESS")


def connect_test_database(env):
    os.environ["MONGO_DATABASE"] = TEST_DATABASE

    sys.path.insert(0, str(ROOT / "database"))
    from mongo_connection import get_database

    client, db = get_database()

    require(
        db.name == TEST_DATABASE,
        f"Unsafe database selected: {db.name}",
    )

    return client, db


def verify_database(db):
    print("\n=== VERIFY ISOLATED DATABASE ===", flush=True)

    ids = {
        str(doc["_id"])
        for doc in db["complaints"].find({}, {"_id": 1})
    }

    require(
        ids == EXPECTED_IDS,
        f"Unexpected complaint IDs: {ids}",
    )

    for name in AGGREGATES:
        rows = list(db[name].aggregate([
            {
                "$group": {
                    "_id": None,
                    "total": {"$sum": "$complaint_count"},
                }
            }
        ]))

        total = rows[0]["total"] if rows else 0

        require(
            total == 3,
            f"{name}: expected 3, got {total}",
        )

        print(f"{name}: {total} - PASS")

    print("E2E_DATABASE_VALIDATION_SUCCESS")


def verify_merge_report():
    report = read_json(OUTPUT / "mongodb_merge_report.json")

    require(
        report.get("database") == TEST_DATABASE,
        "Merge report references another database",
    )
    require(report["batch_count"] == 3, "Invalid merge batch count")
    require(report["count_after"] == 3, "Invalid database count")
    require(report["inserted"] == 0, "Replay inserted records")
    require(report["modified"] == 0, "Replay modified records")
    require(
        report["complaint_validation_passed"] is True,
        "Merge validation failed",
    )

    print("E2E_IDEMPOTENCY_SUCCESS")


def verify_aggregate_report():
    report = read_json(REPORT_PATHS[0])

    require(
        report["complaint_count"] == 3,
        "Aggregate report complaint count mismatch",
    )
    require(
        report["validation_passed"] is True,
        "Aggregate refresh validation failed",
    )

    for name in AGGREGATES:
        require(
            report["aggregate_sums"][name] == 3,
            f"Aggregate report mismatch: {name}",
        )

    print("E2E_AGGREGATE_REFRESH_SUCCESS")


def main():
    print("=== AUTOMATED END-TO-END VALIDATION ===", flush=True)

    env = os.environ.copy()
    env["MONGO_DATABASE"] = TEST_DATABASE

    # Preserve existing production validation reports.
    saved_reports = {
        path: path.read_bytes() if path.exists() else None
        for path in REPORT_PATHS
    }

    try:
        verify_fixture()

        # Verify database isolation before any write.
        client, db = connect_test_database(env)

        try:
            existing_ids = {
                str(doc["_id"])
                for doc in db["complaints"].find({}, {"_id": 1})
            }

            require(
                existing_ids in (set(), EXPECTED_IDS),
                f"Unexpected existing E2E data: {existing_ids}",
            )
        finally:
            client.close()

        print("\n=== RUN SPARK PROCESSING ===", flush=True)

        run(
            [
                "docker", "compose", "exec", "-T",
                "-e", f"INCREMENTAL_DATE={DATE}",
                "spark",
                "/opt/spark/bin/spark-submit",
                "/workspace/processing/process_incremental.py",
            ],
            env,
        )

        verify_quality()

        print("\n=== MERGE SYNTHETIC COMPLAINTS ===", flush=True)

        run(
            [
                sys.executable,
                "database/merge_incremental.py",
                "--date", DATE,
                "--apply",
            ],
            env,
        )

        print("\n=== REFRESH TEST AGGREGATES ===", flush=True)

        run(
            [
                sys.executable,
                "database/refresh_aggregates.py",
                "--apply",
            ],
            env,
        )

        verify_aggregate_report()

        client, db = connect_test_database(env)

        try:
            verify_database(db)
        finally:
            client.close()

        print("\n=== TEST IDEMPOTENT REPLAY ===", flush=True)

        run(
            [
                sys.executable,
                "database/merge_incremental.py",
                "--date", DATE,
                "--apply",
            ],
            env,
        )

        verify_merge_report()

        print("\n=== VALIDATE DASHBOARD QUERIES ===", flush=True)

        run(
            [
                sys.executable,
                "tests/validate_dashboard.py",
            ],
            env,
        )

        dashboard = read_json(REPORT_PATHS[1])

        require(
            dashboard.get("status") == "success",
            "Dashboard validation failed",
        )
        require(
            dashboard["total_complaints"] == 3,
            "Dashboard complaint count mismatch",
        )

        print("\n====================================")
        print("AUTOMATED_E2E_VALIDATION_SUCCESS")
        print("Database:", TEST_DATABASE)
        print("Source: 6")
        print("Curated: 3")
        print("Rejected: 2")
        print("Duplicates: 1")
        print("Aggregates: 6")
        print("Idempotent replay: PASS")
        print("Dashboard queries: PASS")
        print("====================================")

    finally:
        for path, original in saved_reports.items():
            if original is None:
                if path.exists():
                    path.unlink()
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(original)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"\nAUTOMATED_E2E_VALIDATION_FAILED: {exc}",
            file=sys.stderr,
        )
        sys.exit(1)
