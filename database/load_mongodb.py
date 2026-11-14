
import json
import sys
import time
from datetime import date, datetime, time as datetime_time, timezone
from pathlib import Path

import pyarrow.dataset as ds
from pymongo import ReplaceOne

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database
from create_indexes import create_indexes


RUN_ID = "ede9a58571874947b68f1f81859d2a70"

OUTPUT = ROOT / "data" / "processed" / RUN_ID

BATCH_SIZE = 1000

AGGREGATES = {
    "monthly_trends": "aggregates/monthly",
    "issue_statistics": "aggregates/issues",
    "company_statistics": "aggregates/companies",
    "state_statistics": "aggregates/states",
    "channel_statistics": "aggregates/channels",
    "response_statistics": "aggregates/responses",
}


def bson_value(value):
    """Convert Arrow/Python values into BSON-safe values."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    if isinstance(value, date):
        return datetime.combine(
            value, datetime_time.min, tzinfo=timezone.utc
    )

    if isinstance(value, dict):
        return {
            key: bson_value(item)
            for key, item in value.items()
        }

    if isinstance(value, list):
        return [bson_value(item) for item in value]

    return value


def parquet_batches(path, batch_size=BATCH_SIZE):
    if not path.is_dir():
        raise FileNotFoundError(
            f"Missing Parquet directory: {path}"
        )

    dataset = ds.dataset(
        str(path),
        format="parquet",
    )

    for batch in dataset.to_batches(
        batch_size=batch_size
    ):
        yield batch.to_pylist()


def load_complaints(db, expected_count):
    collection = db["complaints"]

    processed = 0
    inserted = 0
    modified = 0
    matched = 0

    start = time.perf_counter()

    for rows in parquet_batches(
        OUTPUT / "curated"
    ):
        operations = []

        for row in rows:
            document = bson_value(row)

            complaint_id = document.get(
                "complaint_id"
            )

            if complaint_id is None:
                raise ValueError(
                    "Curated complaint missing ID"
                )

            complaint_id = str(complaint_id)

            document["_id"] = complaint_id
            document["complaint_id"] = complaint_id
            document["source_run_id"] = RUN_ID

            operations.append(
                ReplaceOne(
                    {"_id": complaint_id},
                    document,
                    upsert=True,
                )
            )

        if not operations:
            continue

        result = collection.bulk_write(
            operations,
            ordered=False,
        )

        processed += len(operations)
        inserted += result.upserted_count
        modified += result.modified_count
        matched += result.matched_count

        if processed % 25000 < len(operations):
            print(
                f"Processed {processed:,} "
                f"of {expected_count:,}"
            )

    if processed != expected_count:
        raise RuntimeError(
            "Parquet count mismatch: "
            f"{processed} != {expected_count}"
        )

    elapsed = time.perf_counter() - start

    print("\n=== COMPLAINT LOAD ===")
    print("Processed:", processed)
    print("New documents:", inserted)
    print("Matched existing:", matched)
    print("Modified:", modified)
    print("Elapsed seconds:", round(elapsed, 2))

    return {
        "processed": processed,
        "upserted": inserted,
        "matched": matched,
        "modified": modified,
        "elapsed_seconds": round(elapsed, 2),
    }


def load_aggregate(db, collection_name, relative_path):
    collection = db[collection_name]

    documents = []

    for rows in parquet_batches(
        OUTPUT / relative_path
    ):
        for row in rows:
            documents.append(bson_value(row))

    # These aggregates are small and are rebuilt
    # from the complete historical curated snapshot.
    # Do not use this replacement strategy for
    # incremental ingestion in Phase 6.
    collection.delete_many({})

    if documents:
        collection.insert_many(
            documents, ordered=False
        )

    print(
        f"{collection_name}: "
        f"{len(documents):,} documents"
    )

    return len(documents)


def main():
    report_path = OUTPUT / "quality_report.json"

    if not report_path.is_file():
        raise FileNotFoundError(
            "Missing Phase 4B quality report"
        )

    report = json.loads(
        report_path.read_text(encoding="utf-8")
    )

    if not report["reconciliation_passed"]:
        raise RuntimeError(
            "Phase 4B reconciliation failed"
        )

    if report["source_run_id"] != RUN_ID:
        raise RuntimeError(
            "Unexpected historical source run"
        )

    expected_count = report["curated_count"]

    client, db = get_database()

    try:
        print("Database:", db.name)
        print("Expected complaints:", expected_count)

        # Ensure the unique business key and
        # query indexes exist before loading.
        create_indexes(db)

        complaint_result = load_complaints(
            db, expected_count
        )

        print("\n=== LOADING AGGREGATES ===")

        aggregate_counts = {}

        for collection_name, path in AGGREGATES.items():
            aggregate_counts[collection_name] = (
                load_aggregate(
                    db, collection_name, path
                )
            )

        # Historical loading is expected to produce
        # exactly one document per complaint ID.
        actual_count = db["complaints"].count_documents(
            {"source_run_id": RUN_ID}
        )

        if actual_count != expected_count:
            raise RuntimeError(
                "MongoDB historical count mismatch: "
                f"{actual_count} != {expected_count}"
            )

        load_report = {
            "source_run_id": RUN_ID,
            "database": db.name,
            "expected_complaints": expected_count,
            "historical_documents": actual_count,
            "complaint_load": complaint_result,
            "aggregate_collections": aggregate_counts,
            "completed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "validation_passed": True,
        }

        report_directory = ROOT / "logs"
        report_directory.mkdir(
            parents=True, exist_ok=True
        )

        report_file = (
            report_directory
            / "mongodb_load_report.json"
        )

        report_file.write_text(
            json.dumps(load_report, indent=2),
            encoding="utf-8",
        )

        print("\n=== MONGODB LOAD REPORT ===")
        print(json.dumps(load_report, indent=2))

        print("\nMONGODB_LOAD_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
