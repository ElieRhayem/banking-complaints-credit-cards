import json
import sys
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database

def aggregate(db, pipeline):
    return list(db["complaints"].aggregate(pipeline, allowDiskUse=True))

def main():
    client, db = get_database()
    try:
        total = db["complaints"].count_documents({})

        companies = aggregate(db, [
            {"$group": {
                "_id": "$company",
                "count": {"$sum": 1}
            }},
            {"$sort": {"count": -1}},
            {"$limit": 10}
        ])

        issues = aggregate(db, [
            {"$group": {
                "_id": "$issue",
                "count": {"$sum": 1}
            }},
            {"$sort": {"count": -1}},
            {"$limit": 10}
        ])

        states = aggregate(db, [
            {"$group": {
                "_id": "$state",
                "count": {"$sum": 1}
            }},
            {"$sort": {"count": -1}},
            {"$limit": 10}
        ])

        channels = aggregate(db, [
            {"$group": {
                "_id": "$submitted_via",
                "count": {"$sum": 1}
            }},
            {"$sort": {"count": -1}}
        ])

        responses = aggregate(db, [
            {"$group": {
                "_id": "$company_response_to_consumer",
                "count": {"$sum": 1}
            }},
            {"$sort": {"count": -1}}
        ])

        report = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "database": db.name,
            "total_complaints": total,
            "top_companies": companies,
            "top_issues": issues,
            "top_states": states,
            "submission_channels": channels,
            "company_responses": responses
        }

        output = ROOT / "docs" / "evidence" / "phase8" / "analytical_findings.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(
            json.dumps(report, indent=2, default=str),
            encoding="utf-8"
        )

        print(json.dumps(report, indent=2, default=str))
        print("\nANALYTICAL_FINDINGS_SUCCESS")

    finally:
        client.close()

if __name__ == "__main__":
    main()
