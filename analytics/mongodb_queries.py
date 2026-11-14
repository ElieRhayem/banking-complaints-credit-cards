
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database


def display(title, documents):
    print(f"\n=== {title} ===")

    for document in documents:
        print(document)


def main():
    client, db = get_database()

    try:
        # Query 1: Monthly complaint trend
        monthly = list(
            db["monthly_trends"]
            .find({}, {"_id": 0})
            .sort("year_month", -1)
            .limit(12)
        )

        display(
            "QUERY 1: LAST 12 MONTHS IN DATA",
            monthly,
        )

        # Query 2: Top 10 issue/sub-issue groups
        issues = list(
            db["issue_statistics"]
            .find({}, {"_id": 0})
            .sort("complaint_count", -1)
            .limit(10)
        )

        display(
            "QUERY 2: TOP CREDIT CARD ISSUES",
            issues,
        )

        # Query 3: Top 10 companies
        companies = list(
            db["company_statistics"]
            .find({}, {"_id": 0})
            .sort("complaint_count", -1)
            .limit(10)
        )

        display(
            "QUERY 3: COMPANIES BY COMPLAINT COUNT",
            companies,
        )

        # Query 4: Submission channels
        channels = list(
            db["channel_statistics"]
            .find({}, {"_id": 0})
            .sort("complaint_count", -1)
        )

        display(
            "QUERY 4: SUBMISSION CHANNELS",
            channels,
        )

        # Query 5: Response and timeliness
        responses = list(
            db["response_statistics"]
            .find({}, {"_id": 0})
            .sort("complaint_count", -1)
        )

        display(
            "QUERY 5: RESPONSE OUTCOMES",
            responses,
        )

        # Bonus: geographic distribution
        states = list(
            db["state_statistics"]
            .find({}, {"_id": 0})
            .sort("complaint_count", -1)
            .limit(10)
        )

        display(
            "BONUS: TOP 10 STATES",
            states,
        )

        print("\nMONGODB_ANALYTICS_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
