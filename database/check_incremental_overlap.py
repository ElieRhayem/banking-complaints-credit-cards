import sys
from pathlib import Path

import pyarrow.dataset as ds

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database

DATE = "2026-11-13"

PARQUET_DIR = (
    ROOT
    / "data"
    / "incremental_processed"
    / f"ingest_date={DATE}"
    / "curated"
)

if not PARQUET_DIR.is_dir():
    raise RuntimeError(
        f"Incremental curated Parquet directory not found: {PARQUET_DIR}"
    )

dataset = ds.dataset(
    str(PARQUET_DIR),
    format="parquet"
)

table = dataset.to_table(
    columns=["complaint_id"]
)

ids = [
    str(value)
    for value in table["complaint_id"].to_pylist()
]

if len(ids) != len(set(ids)):
    raise RuntimeError(
        "Duplicate Complaint IDs in incremental curated records"
    )

client, db = get_database()

try:
    collection = db["complaints"]

    existing = list(
        collection.find(
            {"_id": {"$in": ids}},
            {"_id": 1, "source_record_hash": 1}
        )
    )

    existing_ids = {
        str(document["_id"])
        for document in existing
    }

    new_ids = sorted(
        set(ids) - existing_ids
    )

    print("\n=== INCREMENTAL MONGODB OVERLAP ===")
    print("Database:", db.name)
    print("Incremental curated records:", len(ids))
    print("Already in MongoDB:", len(existing_ids))
    print("Not yet in MongoDB:", len(new_ids))
    print(
        "Current MongoDB documents:",
        collection.count_documents({})
    )

    print("\nExisting IDs:")
    for complaint_id in sorted(existing_ids):
        print(" ", complaint_id)

    print("\nNew IDs:")
    for complaint_id in new_ids:
        print(" ", complaint_id)

    print("\nMongoDB modified: No")
    print("INCREMENTAL_OVERLAP_CHECK_SUCCESS")

finally:
    client.close()
