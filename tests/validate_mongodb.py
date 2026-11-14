
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database


RUN_ID = "ede9a58571874947b68f1f81859d2a70"

REPORT_PATH = (
    ROOT / "data" / "processed"
    / RUN_ID / "quality_report.json"
)


def aggregate_total(collection):
    result = list(
        collection.aggregate([
            {
                "$group": {
                    "_id": None,
                    "total": {
                        "$sum": "$complaint_count"
                    },
                }
            }
        ])
    )

    return result[0]["total"] if result else 0


def main():
    report = json.loads(
        REPORT_PATH.read_text(encoding="utf-8")
    )

    expected = report["curated_count"]

    client, db = get_database()

    try:
        complaints = db["complaints"]

        actual = complaints.count_documents(
            {"source_run_id": RUN_ID}
        )

        assert actual == expected, (
            f"Expected {expected}, got {actual}"
        )

        # MongoDB enforces uniqueness of _id.
        indexes = complaints.index_information()

        assert "_id_" in indexes

        required_indexes = [
            "idx_received_date",
            "idx_year_month",
            "idx_company",
            "idx_state",
            "idx_issue",
            "idx_company_received_date",
        ]

        for index_name in required_indexes:
            assert index_name in indexes, (
                f"Missing index: {index_name}"
            )

        aggregate_names = [
            "monthly_trends",
            "issue_statistics",
            "company_statistics",
            "state_statistics",
            "channel_statistics",
            "response_statistics",
        ]

        for name in aggregate_names:
            total = aggregate_total(db[name])

            print(
                f"{name}: total={total:,}"
            )

            assert total == expected, (
                f"{name} aggregate mismatch: "
                f"{total} != {expected}"
            )

        # Check that historical records have
        # the expected domain source marker.
        assert complaints.count_documents({
            "source_run_id": RUN_ID,
            "complaint_id": {"$exists": False}
        }) == 0

        print("\nExpected complaints:", expected)
        print("MongoDB complaints:", actual)
        print("All aggregate totals:", expected)

        print("\nMONGODB_VALIDATION_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
