
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATE = "2026-10-01"
BASE = ROOT / "data" / "incremental" / f"ingest_date={DATE}"

FIELDS = [
    "date_received", "product", "sub_product", "issue", "sub_issue",
    "company_public_response", "company", "state", "zip_code",
    "tags", "submitted_via", "date_sent_to_company",
    "company_response_to_consumer", "timely_response", "complaint_id",
]

def complaint(cid, product, received="2026-10-01", **changes):
    row = {
        "date_received": received,
        "product": product,
        "sub_product": "General-purpose credit card or charge card",
        "issue": "Problem with a purchase",
        "sub_issue": "Other problem",
        "company_public_response": "",
        "company": "Synthetic Test Bank",
        "state": "NY",
        "zip_code": "10001",
        "tags": "",
        "submitted_via": "Web",
        "date_sent_to_company": "2026-10-02",
        "company_response_to_consumer": "Closed with explanation",
        "timely_response": "Yes",
        "complaint_id": cid,
    }
    row.update(changes)
    return row

snapshots = {
    "Credit card": [
        complaint("990000001", "Credit card"),
        complaint("990000002", "Credit card"),
        complaint("invalid-id", "Credit card"),
    ],
    "Credit card or prepaid card": [
        complaint("990000003", "Credit card or prepaid card"),
        complaint("990000003", "Credit card or prepaid card"),
        complaint("990000004", "Credit card or prepaid card",
                  received="not-a-date"),
    ],
}

if BASE.exists():
    raise RuntimeError(f"Refusing to overwrite existing test data: {BASE}")

BASE.mkdir(parents=True)
selected = {}

for index, (product, rows) in enumerate(snapshots.items(), start=1):
    run_id = f"e2e_sample_{index}"
    selected[product] = run_id
    folder = BASE / f"run_id={run_id}"
    folder.mkdir()

    csv_path = folder / "complaints.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    content = csv_path.read_bytes()

    manifest = {
        "run_id": run_id,
        "requested_date": DATE,
        "requested_product": product,
        "status": "extracted_and_validated",
        "minio_uploaded": True,
        "record_count": len(rows),
        "csv_sha256": hashlib.sha256(content).hexdigest(),
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        "test_only": True,
    }

    (folder / "manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )

selection = {
    "date": DATE,
    "selected_runs": selected,
    "test_only": True,
}

(BASE / "selected_runs.json").write_text(
    json.dumps(selection, indent=2), encoding="utf-8"
)

print("E2E_SAMPLE_CREATED")
print("Input:", BASE)
print("Source rows:", sum(len(rows) for rows in snapshots.values()))
print("Expected rejected: 2")
print("Expected duplicates: 1")
print("Expected curated: 3")
