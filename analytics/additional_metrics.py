import json
import sys
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database

def main():
    client, db = get_database()

    try:
        complaints = db["complaints"]
        total = complaints.count_documents({})

        print("=== FINAL ANALYTICAL METRICS ===")
        print("Total complaints:", total)

        # 1. Monthly trends
        monthly = list(
            db["monthly_trends"]
            .find({}, {"_id": 0, "year_month": 1, "complaint_count": 1})
            .sort("year_month", -1)
            .limit(13)
        )

        monthly.reverse()

        changes = []

        for previous, current in zip(monthly, monthly[1:]):
            previous_count = previous["complaint_count"]
            current_count = current["complaint_count"]

            change_pct = (
                round(
                    (current_count - previous_count)
                    / previous_count * 100,
                    2
                )
                if previous_count else None
            )

            changes.append({
                "month": current["year_month"],
                "complaints": current_count,
                "previous_month": previous["year_month"],
                "previous_complaints": previous_count,
                "change_pct": change_pct
            })

        # 2. Top sub-issues
        sub_issues = list(complaints.aggregate([
            {"$match": {
                "sub_issue": {"$nin": [None, ""]}
            }},
            {"$group": {
                "_id": "$sub_issue",
                "count": {"$sum": 1}
            }},
            {"$sort": {"count": -1}},
            {"$limit": 10}
        ], allowDiskUse=True))

        # 3. Timely response categories
        timeliness = list(complaints.aggregate([
            {"$group": {
                "_id": "$timely_response_normalized",
                "count": {"$sum": 1}
            }},
            {"$sort": {"count": -1}}
        ]))

        # 4. Receipt-to-company lag
        lag = list(complaints.aggregate([
            {"$match": {
                "receipt_to_company_days": {
                    "$type": "number",
                    "$gte": 0
                }
            }},
            {"$group": {
                "_id": None,
                "average_days": {
                    "$avg": "$receipt_to_company_days"
                },
                "minimum_days": {
                    "$min": "$receipt_to_company_days"
                },
                "maximum_days": {
                    "$max": "$receipt_to_company_days"
                },
                "records": {"$sum": 1}
            }}
        ]))

        # 5. Missingness
        fields = [
            "company", "issue", "sub_issue", "state",
            "submitted_via", "date_sent_to_company",
            "company_response_to_consumer"
        ]

        completeness = {}

        for field in fields:
            missing = complaints.count_documents({
                "$or": [
                    {field: None},
                    {field: ""},
                    {field: {"$exists": False}}
                ]
            })

            completeness[field] = {
                "missing": missing,
                "missing_pct": round(
                    missing / total * 100, 2
                ) if total else None
            }

        report = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_complaints": total,
            "monthly_changes": changes,
            "top_sub_issues": sub_issues,
            "timely_response_categories": timeliness,
            "receipt_to_company_lag": lag,
            "field_completeness": completeness
        }

        output = (
            ROOT / "docs" / "evidence" / "phase8"
            / "additional_analytical_metrics.json"
        )

        output.parent.mkdir(parents=True, exist_ok=True)

        output.write_text(
            json.dumps(report, indent=2, default=str),
            encoding="utf-8"
        )

        print(json.dumps(report, indent=2, default=str))
        print("\nADDITIONAL_ANALYTICAL_METRICS_SUCCESS")

    finally:
        client.close()

if __name__ == "__main__":
    main()
