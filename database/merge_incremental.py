import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.dataset as ds
from pymongo import UpdateOne

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database
from load_mongodb import bson_value

BUSINESS_FIELDS = [
    "product", "sub_product", "issue", "sub_issue",
    "company_public_response", "company", "state",
    "zip_code", "tags", "submitted_via",
    "company_response_to_consumer", "timely_response",
    "product_normalized", "sub_product_normalized",
    "received_date", "sent_date",
    "timely_response_normalized", "year", "month",
    "year_month", "receipt_to_company_days",
    "suspicious_date_flag", "unknown_timeliness_flag",
    "missing_issue_flag",
]


def read_batch(target_date):
    folder = (
        ROOT / "data" / "incremental_processed"
        / f"ingest_date={target_date}"
    )

    report_path = folder / "quality_report.json"

    if not report_path.is_file():
        raise RuntimeError("Incremental quality report missing")

    quality = json.loads(report_path.read_text(encoding="utf-8"))

    if not quality.get("reconciliation_passed"):
        raise RuntimeError("Spark reconciliation did not pass")

    if quality.get("requested_date") != target_date:
        raise RuntimeError("Quality report date mismatch")

    parquet_folder = folder / "curated"

    if not parquet_folder.is_dir():
        raise RuntimeError("Curated Parquet directory missing")

    dataset = ds.dataset(str(parquet_folder), format="parquet")
    rows = dataset.to_table().to_pylist()

    if len(rows) != quality["curated_count"]:
        raise RuntimeError("Curated row count mismatch")

    documents = []

    for row in rows:
        # Hive-style directory partition fields must not
        # become MongoDB complaint fields.
        row.pop("ingest_date", None)

        document = bson_value(row)
        complaint_id = str(document["complaint_id"])

        if not complaint_id.isdigit():
            raise RuntimeError("Invalid curated Complaint ID")

        document["_id"] = complaint_id
        document["complaint_id"] = complaint_id

        documents.append(document)

    ids = [doc["_id"] for doc in documents]

    if len(ids) != len(set(ids)):
        raise RuntimeError("Duplicate IDs in curated batch")

    return folder, quality, documents


def normalize_comparison_value(value):
    """
    Normalize datetime values for comparison.

    PyMongo returns naive UTC datetimes by default.
    Incoming Parquet dates are converted to aware UTC datetimes.
    """
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)

        return value.astimezone(timezone.utc)

    return value

def business_changed(existing, incoming):
    return any(
        normalize_comparison_value(existing.get(field))
        != normalize_comparison_value(incoming.get(field))
        for field in BUSINESS_FIELDS
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write changes to MongoDB; default is dry run",
    )
    args = parser.parse_args()

    folder, quality, incoming = read_batch(args.date)

    client, db = get_database()

    try:
        collection = db["complaints"]

        before_count = collection.count_documents({})

        ids = [doc["_id"] for doc in incoming]

        existing = {
            str(doc["_id"]): doc
            for doc in collection.find({"_id": {"$in": ids}})
        }

        new_docs = []
        changed_docs = []
        unchanged_docs = []

        for document in incoming:
            old = existing.get(document["_id"])

            if old is None:
                new_docs.append(document)
            elif business_changed(old, document):
                changed_docs.append(document)
            else:
                unchanged_docs.append(document)

        print("\n=== INCREMENTAL MERGE PREVIEW ===")
        print("Database:", db.name)
        print("Date:", args.date)
        print("Incremental curated:", len(incoming))
        print("New:", len(new_docs))
        print("Changed:", len(changed_docs))
        print("Unchanged:", len(unchanged_docs))
        print("MongoDB count before:", before_count)
        print("Expected count after:", before_count + len(new_docs))
        print("Mode:", "APPLY" if args.apply else "DRY RUN")

        if not args.apply:
            print("MongoDB modified: No")
            print("INCREMENTAL_MERGE_DRY_RUN_SUCCESS")
            return

        now = datetime.now(timezone.utc)

        operations = []

        for document in new_docs:
            document["source_run_id"] = (
                "incremental_" + args.date
            )
            document["ingestion_type"] = "incremental"
            document["first_ingested_at"] = now
            document["last_updated_at"] = now

            fields = {
                key: value
                for key, value in document.items()
                if key != "_id"
            }

            operations.append(
                UpdateOne(
                    {"_id": document["_id"]},
                    {"$setOnInsert": fields},
                    upsert=True,
                )
            )

        for document in changed_docs:
            fields = {
                key: value
                for key, value in document.items()
                if key not in ("_id", "ingest_date")
            }

            # Preserve original historical provenance.
            fields.pop("source_run_id", None)
            fields["last_updated_at"] = now

            operations.append(
                UpdateOne(
                    {"_id": document["_id"]},
                    {"$set": fields},
                    upsert=False,
                )
            )

        if operations:
            result = collection.bulk_write(
                operations,
                ordered=True,
            )

            inserted = result.upserted_count
            modified = result.modified_count
        else:
            inserted = 0
            modified = 0

        after_count = collection.count_documents({})

        if after_count != before_count + inserted:
            raise RuntimeError(
                "MongoDB document count reconciliation failed"
            )

        for complaint_id in ids:
            if collection.count_documents(
                {"_id": complaint_id}
            ) != 1:
                raise RuntimeError(
                    f"Complaint ID validation failed: {complaint_id}"
                )

        report = {
            "date": args.date,
            "database": db.name,
            "batch_count": len(incoming),
            "new_at_preview": len(new_docs),
            "changed_at_preview": len(changed_docs),
            "unchanged_at_preview": len(unchanged_docs),
            "inserted": inserted,
            "modified": modified,
            "count_before": before_count,
            "count_after": after_count,
            "complaint_validation_passed": True,
            "aggregates_refreshed": False,
            "completed_at_utc": now.isoformat(),
        }

        report_path = folder / "mongodb_merge_report.json"
        report_path.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8",
        )

        print("\n=== INCREMENTAL MERGE RESULT ===")
        print(json.dumps(report, indent=2))
        print("INCREMENTAL_MONGODB_MERGE_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
