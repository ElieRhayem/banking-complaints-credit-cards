
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database


def aggregate(db, pipeline):
    return list(db["complaints"].aggregate(pipeline, allowDiskUse=True))


def grouped_counts(db, field, limit=None):
    pipeline = [
        {
            "$group": {
                "_id": f"${field}",
                "count": {"$sum": 1},
            }
        },
        {"$sort": {"count": -1, "_id": 1}},
    ]

    if limit is not None:
        pipeline.append({"$limit": limit})

    return aggregate(db, pipeline)


def yearly_counts(db):
    return aggregate(db, [
        {
            "$group": {
                "_id": "$year",
                "count": {"$sum": 1},
            }
        },
        {"$sort": {"_id": 1}},
    ])


def monthly_counts(db):
    return aggregate(db, [
        {
            "$group": {
                "_id": "$year_month",
                "count": {"$sum": 1},
            }
        },
        {"$sort": {"_id": 1}},
    ])


def yearly_channels(db):
    return aggregate(db, [
        {
            "$group": {
                "_id": {
                    "year": "$year",
                    "channel": "$submitted_via",
                },
                "count": {"$sum": 1},
            }
        },
        {
            "$sort": {
                "_id.year": 1,
                "_id.channel": 1,
            }
        },
    ])


def yearly_responses(db):
    return aggregate(db, [
        {
            "$group": {
                "_id": {
                    "year": "$year",
                    "response": "$company_response_to_consumer",
                },
                "count": {"$sum": 1},
            }
        },
        {
            "$sort": {
                "_id.year": 1,
                "_id.response": 1,
            }
        },
    ])


def calculate_timeliness(rows):
    counts = {
        str(row["_id"]).strip().lower(): row["count"]
        for row in rows
        if row["_id"] is not None
    }

    yes = counts.get("yes", 0)
    no = counts.get("no", 0)

    valid = yes + no
    total = sum(row["count"] for row in rows)
    unknown = total - valid

    percentage = (
        round(yes / valid * 100, 2)
        if valid > 0
        else None
    )

    return {
        "yes": yes,
        "no": no,
        "valid": valid,
        "unknown": unknown,
        "percentage": percentage,
    }


def main():
    client, db = get_database()

    try:
        total = db["complaints"].count_documents({})

        companies = grouped_counts(db, "company", 10)
        issues = grouped_counts(db, "issue", 10)
        states = grouped_counts(db, "state", 10)
        channels = grouped_counts(db, "submitted_via")
        responses = grouped_counts(
            db, "company_response_to_consumer"
        )

        # Exclude unavailable sub-issue values.
        subissues = aggregate(db, [
            {
                "$match": {
                    "sub_issue": {
                        "$exists": True,
                        "$nin": [None, "", "Unknown", "unknown"],
                    }
                }
            },
            {
                "$group": {
                    "_id": "$sub_issue",
                    "count": {"$sum": 1},
                }
            },
            {"$sort": {"count": -1, "_id": 1}},
            {"$limit": 10},
        ])

        timeliness_rows = grouped_counts(
            db, "timely_response_normalized"
        )

        report = {
            "generated_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "database": db.name,
            "total_complaints": total,

            # Original analytical findings
            "top_companies": companies,
            "top_issues": issues,
            "top_states": states,
            "submission_channels": channels,
            "company_responses": responses,

            # Additional evidence for project-charter questions
            "top_subissues": subissues,
            "yearly_complaints": yearly_counts(db),
            "monthly_complaints": monthly_counts(db),
            "yearly_submission_channels": yearly_channels(db),
            "yearly_company_responses": yearly_responses(db),
            "response_timeliness": calculate_timeliness(
                timeliness_rows
            ),
        }

        # Reconciliation checks
        assert sum(
            row["count"] for row in report["yearly_complaints"]
        ) == total, "Yearly counts do not reconcile"

        assert sum(
            row["count"] for row in channels
        ) == total, "Channel counts do not reconcile"

        assert sum(
            row["count"] for row in responses
        ) == total, "Response counts do not reconcile"

        assert sum(
            row["count"]
            for row in report["yearly_submission_channels"]
        ) == total, "Yearly channel counts do not reconcile"

        assert sum(
            row["count"]
            for row in report["yearly_company_responses"]
        ) == total, "Yearly response counts do not reconcile"

        assert (
            report["response_timeliness"]["valid"]
            + report["response_timeliness"]["unknown"]
            == total
        ), "Timeliness counts do not reconcile"

        output = (
            ROOT / "docs" / "evidence" /
            "phase8" / "analytical_findings.json"
        )

        output.parent.mkdir(parents=True, exist_ok=True)

        output.write_text(
            json.dumps(report, indent=2, default=str),
            encoding="utf-8",
        )

        print(f"Database: {db.name}")
        print(f"Total complaints: {total:,}")
        print(f"Yearly periods: {len(report['yearly_complaints'])}")
        print(f"Monthly periods: {len(report['monthly_complaints'])}")
        print(f"Top sub-issues: {len(subissues)}")
        print(
            "Yearly channel groups: "
            f"{len(report['yearly_submission_channels'])}"
        )
        print(
            "Yearly response groups: "
            f"{len(report['yearly_company_responses'])}"
        )
        print(
            "Timely response rate: "
            f"{report['response_timeliness']['percentage']}%"
        )

        print("\nANALYTICAL_FINDINGS_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
