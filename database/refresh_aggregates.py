import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pymongo import ASCENDING

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database

AGGREGATES = {
    "monthly_trends": ["year_month"],
    "issue_statistics": ["issue", "sub_issue"],
    "company_statistics": ["company"],
    "state_statistics": ["state"],
    "channel_statistics": ["submitted_via"],
    "response_statistics": [
        "company_response_to_consumer",
        "timely_response_normalized",
    ],
}


def complaint_sum(collection):
    result = list(collection.aggregate([
        {
            "$group": {
                "_id": None,
                "total": {"$sum": "$complaint_count"}
            }
        }
    ]))
    return result[0]["total"] if result else 0


def aggregate_pipeline(fields, output_collection):
    group_id = {field: f"${field}" for field in fields}

    projection = {
        "_id": 0,
        "complaint_count": 1,
    }
    projection.update({
        field: f"$_id.{field}" for field in fields
    })

    return [
        {
            "$group": {
                "_id": group_id,
                "complaint_count": {"$sum": 1},
            }
        },
        {"$project": projection},
        {"$out": output_collection},
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Build and replace aggregate collections",
    )
    args = parser.parse_args()

    client, db = get_database()

    try:
        total = db["complaints"].count_documents({})

        print("=== AGGREGATE REFRESH ===")
        print("Database:", db.name)
        print("Total complaints:", total)
        print("Mode:", "APPLY" if args.apply else "PREVIEW")

        for name in AGGREGATES:
            current_sum = complaint_sum(db[name])
            print(
                f"{name}: current={current_sum}, "
                f"expected={total}, "
                f"difference={total - current_sum}"
            )

        if not args.apply:
            print("MongoDB modified: No")
            print("AGGREGATE_REFRESH_PREVIEW_SUCCESS")
            return

        # Avoid overwriting backups from earlier executions.
        run_id = datetime.now(
            timezone.utc
        ).strftime("%Y%m%d_%H%M%S_%f")

        staged = {}
        backups = {}

        # Stage and validate ALL collections before
        # replacing any live aggregate collection.
        for name, fields in AGGREGATES.items():
            stage = f"__stage_{name}_{run_id}"

            list(db["complaints"].aggregate(
                aggregate_pipeline(fields, stage),
                allowDiskUse=True,
            ))

            stage_collection = db[stage]

            stage_collection.create_index(
                [(field, ASCENDING) for field in fields],
                unique=True,
                name="uq_aggregate_key",
            )

            stage_sum = complaint_sum(stage_collection)
            stage_count = stage_collection.count_documents({})

            if stage_sum != total:
                raise RuntimeError(
                    f"{name} staging mismatch: "
                    f"{stage_sum} != {total}"
                )

            if stage_count == 0 and total > 0:
                raise RuntimeError(
                    f"{name} staging collection is empty"
                )

            staged[name] = stage

            print(
                f"STAGED {name}: "
                f"{stage_count} groups, "
                f"{stage_sum} complaints"
            )

        # Confirm source count has not changed during
        # staging. Run this job while ingestion is paused.
        if db["complaints"].count_documents({}) != total:
            raise RuntimeError(
                "Complaint count changed during staging"
            )

        # Back up all live aggregates before swapping.
        for name in AGGREGATES:
            backup = f"__backup_{name}_{run_id}"

            list(db[name].aggregate([
                {"$match": {}},
                {"$out": backup},
            ]))

            if (
                db[backup].count_documents({})
                != db[name].count_documents({})
            ):
                raise RuntimeError(
                    f"Backup validation failed for {name}"
                )

            backups[name] = backup
            print(f"BACKED UP {name} -> {backup}")

        # Each rename replaces one live collection.
        # The six swaps are sequential, not one
        # multi-collection atomic transaction.
        for name, stage in staged.items():
            db[stage].rename(name, dropTarget=True)

            final_sum = complaint_sum(db[name])

            if final_sum != total:
                raise RuntimeError(
                    f"Final aggregate mismatch for {name}"
                )

            print(
                f"REFRESHED {name}: "
                f"{db[name].count_documents({})} groups"
            )

        final_count = db["complaints"].count_documents({})

        if final_count != total:
            raise RuntimeError(
                "Complaint collection changed during refresh"
            )

        report = {
            "complaint_count": total,
            "aggregate_counts": {
                name: db[name].count_documents({})
                for name in AGGREGATES
            },
            "aggregate_sums": {
                name: complaint_sum(db[name])
                for name in AGGREGATES
            },
            "backup_collections": backups,
            "validation_passed": True,
            "completed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
        }

        report_path = ROOT / "logs" / "aggregate_refresh_report.json"
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8",
        )

        print("\n=== FINAL RECONCILIATION ===")
        print(json.dumps(report, indent=2))
        print("AGGREGATE_REFRESH_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
