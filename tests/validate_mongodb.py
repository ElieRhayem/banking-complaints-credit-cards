import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database


AGGREGATES = [
    "monthly_trends",
    "issue_statistics",
    "company_statistics",
    "state_statistics",
    "channel_statistics",
    "response_statistics",
]

REQUIRED_INDEXES = [
    "idx_received_date",
    "idx_year_month",
    "idx_company",
    "idx_state",
    "idx_issue",
    "idx_company_received_date",
]

VALID_PRODUCTS = [
    "Credit card",
    "Credit card or prepaid card",
]


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def aggregate_total(collection):
    result = list(
        collection.aggregate([
            {
                "$group": {
                    "_id": None,
                    "total": {
                        "$sum": "$complaint_count"
                    }
                }
            }
        ])
    )

    return result[0]["total"] if result else 0


def main():
    client, db = get_database()

    try:
        complaints = db["complaints"]

        total = complaints.count_documents({})

        check(
            total > 0,
            "MongoDB complaints collection is empty"
        )

        print("\n=== MONGODB VALIDATION ===")
        print(f"Total complaints: {total:,}")

        # Validate required indexes.
        indexes = complaints.index_information()

        check(
            "_id_" in indexes,
            "Missing MongoDB _id index"
        )

        for index_name in REQUIRED_INDEXES:
            check(
                index_name in indexes,
                f"Missing index: {index_name}"
            )

        print("Required indexes: PASS")

        # Validate complaint IDs.
        missing_ids = complaints.count_documents({
            "$or": [
                {"complaint_id": {"$exists": False}},
                {"complaint_id": None},
                {"complaint_id": ""}
            ]
        })

        check(
            missing_ids == 0,
            f"Missing complaint IDs: {missing_ids}"
        )

        # Detect duplicate complaint IDs independently
        # of MongoDB's _id uniqueness constraint.
        duplicates = list(
            complaints.aggregate([
                {
                    "$group": {
                        "_id": "$complaint_id",
                        "count": {"$sum": 1}
                    }
                },
                {
                    "$match": {
                        "count": {"$gt": 1}
                    }
                },
                {"$limit": 1}
            ], allowDiskUse=True)
        )

        check(
            not duplicates,
            f"Duplicate complaint IDs found: {duplicates}"
        )

        print("Complaint ID uniqueness: PASS")

        # Validate product domain.
        invalid_products = complaints.count_documents({
            "product": {"$nin": VALID_PRODUCTS}
        })

        check(
            invalid_products == 0,
            f"Invalid product categories: {invalid_products}"
        )

        print("Product categories: PASS")

        # Validate required dates.
        missing_dates = complaints.count_documents({
            "$or": [
                {"received_date": {"$exists": False}},
                {"received_date": None}
            ]
        })

        check(
            missing_dates == 0,
            f"Missing received dates: {missing_dates}"
        )

        print("Received dates: PASS")

        # Validate aggregate reconciliation.
        for name in AGGREGATES:
            actual = aggregate_total(db[name])

            check(
                actual == total,
                f"{name}: {actual:,} != {total:,}"
            )

            print(f"{name}: {actual:,} - PASS")

        print("\nMONGODB_VALIDATION_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
