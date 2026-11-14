import sys
from pathlib import Path

import pyarrow.dataset as ds

ROOT = Path.cwd()
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database
from load_mongodb import bson_value
from merge_incremental import BUSINESS_FIELDS

folder = (
    ROOT
    / "data"
    / "incremental_processed"
    / "ingest_date=2026-11-13"
    / "curated"
)

dataset = ds.dataset(str(folder), format="parquet")
rows = dataset.to_table().to_pylist()

if not rows:
    raise RuntimeError("No incremental records found")

incoming = bson_value(rows[0])
incoming.pop("ingest_date", None)

complaint_id = str(incoming["complaint_id"])

client, db = get_database()

try:
    existing = db["complaints"].find_one({"_id": complaint_id})

    if existing is None:
        raise RuntimeError("Complaint not found in MongoDB")

    print("Complaint ID:", complaint_id)
    print("\n=== BUSINESS FIELD DIFFERENCES ===")

    differences = 0

    for field in BUSINESS_FIELDS:
        old = existing.get(field)
        new = incoming.get(field)

        if old != new:
            differences += 1

            print("\nField:", field)
            print("MongoDB value:", repr(old))
            print("Incoming value:", repr(new))
            print("MongoDB type:", type(old).__name__)
            print("Incoming type:", type(new).__name__)

    print("\nTotal different fields:", differences)

    if differences == 0:
        print("BUSINESS_FIELDS_MATCH")
    else:
        print("BUSINESS_FIELD_DIFFERENCES_FOUND")

    print("MongoDB modified: No")

finally:
    client.close()
