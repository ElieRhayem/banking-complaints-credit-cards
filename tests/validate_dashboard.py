import json
import sys
from datetime import datetime, timezone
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

REQUIRED_FIELDS = [
    "complaint_id",
    "received_date",
    "company",
    "issue",
    "state",
    "submitted_via",
]

def main():
    client, db = get_database()
    results = {}

    try:
        complaints = db["complaints"]
        total = complaints.count_documents({})

        assert total > 0, "Complaint collection is empty"
        results["total_complaints"] = total

        print("=== PHASE 7 DASHBOARD VALIDATION ===")
        print(f"Total complaints: {total:,}")

        for name in AGGREGATES:
            rows = list(db[name].aggregate([
                {
                    "$group": {
                        "_id": None,
                        "total": {"$sum": "$complaint_count"}
                    }
                }
            ]))

            aggregate_total = rows[0]["total"] if rows else 0

            assert aggregate_total == total, (
                f"{name}: {aggregate_total} != {total}"
            )

            results[name] = {
                "total": aggregate_total,
                "passed": True,
            }

            print(f"{name}: {aggregate_total:,} - PASS")

        sample = complaints.find_one(
            {},
            {field: 1 for field in REQUIRED_FIELDS}
        )

        assert sample is not None

        for field in REQUIRED_FIELDS:
            assert field in sample, f"Missing field: {field}"

        print("Required dashboard fields: PASS")

        company = complaints.find_one(
            {"company": {"$nin": [None, ""]}},
            {"company": 1}
        )

        assert company is not None

        company_count = complaints.count_documents({
            "company": company["company"]
        })

        assert 0 < company_count <= total
        print("Company filter query: PASS")

        state = complaints.find_one(
            {"state": {"$nin": [None, ""]}},
            {"state": 1}
        )

        assert state is not None

        state_count = complaints.count_documents({
            "state": state["state"]
        })

        assert 0 < state_count <= total
        print("State filter query: PASS")

        recent = list(
            complaints.find(
                {},
                {"_id": 0, "complaint_id": 1, "received_date": 1}
            )
            .sort("received_date", -1)
            .limit(25)
        )

        assert len(recent) > 0
        print("Complaint explorer query: PASS")

        results["required_fields_passed"] = True
        results["company_filter_passed"] = True
        results["state_filter_passed"] = True
        results["complaint_explorer_passed"] = True
        results["status"] = "success"
        results["validated_at_utc"] = (
            datetime.now(timezone.utc).isoformat()
        )

        output = ROOT / "logs" / "dashboard_validation_report.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(
            json.dumps(results, indent=2),
            encoding="utf-8"
        )

        print(f"Report: {output}")
        print("DASHBOARD_VALIDATION_SUCCESS")

    finally:
        client.close()

if __name__ == "__main__":
    main()
