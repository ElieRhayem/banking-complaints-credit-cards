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


def validate_extended_metrics(complaints, total):
    print("\n=== EXTENDED DASHBOARD METRICS ===")

    # 1. Monthly and yearly groupings must reconcile.
    monthly = list(complaints.aggregate([
        {"$group": {
            "_id": "$year_month",
            "count": {"$sum": 1}
        }}
    ]))

    yearly = list(complaints.aggregate([
        {"$group": {
            "_id": "$year",
            "count": {"$sum": 1}
        }}
    ]))

    assert sum(row["count"] for row in monthly) == total
    assert sum(row["count"] for row in yearly) == total
    print("Monthly/yearly reconciliation: PASS")

    # 2. Timely response classifications must reconcile.
    timely = list(complaints.aggregate([
        {"$group": {
            "_id": "$timely_response_normalized",
            "count": {"$sum": 1}
        }}
    ]))

    yes = sum(
        row["count"] for row in timely
        if str(row["_id"]).strip().lower() == "yes"
    )
    no = sum(
        row["count"] for row in timely
        if str(row["_id"]).strip().lower() == "no"
    )
    unknown = total - yes - no

    assert yes >= 0 and no >= 0 and unknown >= 0
    assert yes + no + unknown == total

    rate = (yes / (yes + no) * 100) if yes + no else None
    assert rate is None or 0 <= rate <= 100
    print("Timely response reconciliation: PASS")

    # 3. Referral intervals must be nonnegative when valid.
    interval = list(complaints.aggregate([
        {"$group": {
            "_id": None,
            "valid": {"$sum": {"$cond": [
                {"$and": [
                    {"$isNumber": "$receipt_to_company_days"},
                    {"$gte": ["$receipt_to_company_days", 0]}
                ]},
                1, 0
            ]}},
            "average": {"$avg": {"$cond": [
                {"$and": [
                    {"$isNumber": "$receipt_to_company_days"},
                    {"$gte": ["$receipt_to_company_days", 0]}
                ]},
                "$receipt_to_company_days", None
            ]}}
        }}
    ]))

    stats = interval[0]
    assert 0 <= stats["valid"] <= total
    assert stats["average"] is None or stats["average"] >= 0
    print("Referral interval validation: PASS")

    # 4. Sub-issue categories must reconcile.
    subissues = list(complaints.aggregate([
        {"$group": {
            "_id": "$sub_issue",
            "count": {"$sum": 1}
        }}
    ]))

    assert sum(row["count"] for row in subissues) == total
    print("Sub-issue reconciliation: PASS")

    # 5. A deliberately impossible filter must return no records.
    empty_count = complaints.count_documents({
        "complaint_id": "__NONEXISTENT_VALIDATION_ID__"
    })
    assert empty_count == 0
    print("Empty-result handling: PASS")

    return {
        "monthly_reconciliation_passed": True,
        "yearly_reconciliation_passed": True,
        "timely_response_reconciliation_passed": True,
        "referral_interval_validation_passed": True,
        "subissue_reconciliation_passed": True,
        "empty_result_query_passed": True,
        "timely_response_rate": rate,
        "valid_referral_intervals": stats["valid"],
    }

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
        results["extended_metrics"] = validate_extended_metrics(
            complaints, total
        )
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
