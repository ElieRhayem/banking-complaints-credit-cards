import argparse
import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database

FIELDS = [
    "complaint_id",
    "product",
    "sub_product",
    "issue",
    "sub_issue",
    "company",
    "state",
    "submitted_via",
    "company_response_to_consumer",
    "timely_response_normalized",
]

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=1000)
    parser.add_argument(
        "--output",
        default="data/samples/credit_card_complaints_sample.csv"
    )
    args = parser.parse_args()

    if args.limit < 1 or args.limit > 10000:
        raise ValueError("Sample limit must be between 1 and 10000")

    output = ROOT / args.output
    output.parent.mkdir(parents=True, exist_ok=True)

    client, db = get_database()
    try:
        cursor = (
            db["complaints"]
            .find({}, {field: 1 for field in FIELDS} | {"_id": 0})
            .sort("complaint_id", 1)
            .limit(args.limit)
        )

        count = 0
        with output.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=FIELDS)
            writer.writeheader()

            for record in cursor:
                writer.writerow({
                    field: record.get(field, "")
                    for field in FIELDS
                })
                count += 1

        print(f"SAMPLE_EXPORT_SUCCESS: {count} records")
        print(f"Output: {output}")
    finally:
        client.close()

if __name__ == "__main__":
    main()
