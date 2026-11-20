import argparse
import csv
import hashlib
import io
import json
import logging
import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API_URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
EXPECTED_COLUMNS = [
    "Date received", "Product", "Sub-product", "Issue", "Sub-issue",
    "Company public response", "Company", "State", "ZIP code", "Tags",
    "Submitted via", "Date sent to company",
    "Company response to consumer", "Timely response?", "Complaint ID"
]

MAX_SAFE_RECORDS = 90000
MAX_CSV_BYTES = 100 * 1024 * 1024

def make_session():
    session = requests.Session()
    retry = Retry(
        total=3,
        connect=3,
        read=2,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch_csv(session, target_date, product):
    params = {
        "format": "csv",
        "date_received_min": target_date,
        "date_received_max": target_date,
        "product": product,
    }

    response = session.get(API_URL, params=params, timeout=(15, 120))
    response.raise_for_status()

    if "text/csv" not in response.headers.get("Content-Type", "").lower():
        raise RuntimeError("API did not return a CSV response")

    content = response.content

    if len(content) > MAX_CSV_BYTES:
        raise RuntimeError(
          "CSV response exceeds the configured "
          "100 MiB safety limit"
    )

    if not content:
        raise RuntimeError(
            "API returned an empty response body"
        )

    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise RuntimeError(
            "API response is not valid UTF-8 CSV"
        ) from exc

    reader = csv.DictReader(io.StringIO(text))

    if reader.fieldnames != EXPECTED_COLUMNS:
        raise RuntimeError(f"Unexpected CSV columns: {reader.fieldnames}")

    records = list(reader)

    if len(records) >= MAX_SAFE_RECORDS:
        raise RuntimeError(
            "Export may be incomplete. Record count reached the safety threshold."
        )

    complaint_ids = set()

    for record in records:
        received = datetime.fromisoformat(
            record["Date received"].replace("Z", "+00:00")
        ).date()

        if received.isoformat() != target_date:
            raise RuntimeError("Record outside requested date")

        if record["Product"] != product:
            raise RuntimeError("Record outside requested product")

        complaint_id = record["Complaint ID"].strip()

        if not complaint_id.isdigit():
            raise RuntimeError("Invalid Complaint ID")

        if complaint_id in complaint_ids:
            raise RuntimeError("Duplicate Complaint ID in API response")

        complaint_ids.add(complaint_id)

    return content, len(records)

def fetch_expected_count(session, target_date, product):
    params = {
        "date_received_min": target_date,
        "date_received_max": target_date,
        "product": product,
        "size": 0,
        "no_aggs": "true",
    }

    response = session.get(
        API_URL,
        params=params,
        timeout=(15, 45),
    )
    response.raise_for_status()

    if "application/json" not in response.headers.get(
        "Content-Type", ""
    ).lower():
        raise RuntimeError("Count API did not return JSON")

    try:
        data = response.json()
        total = data["hits"]["total"]
        count = total["value"]
        relation = total["relation"]
    except (ValueError, KeyError, TypeError) as exc:
        raise RuntimeError(
            "Invalid CFPB count response"
        ) from exc

    if relation != "eq":
        raise RuntimeError(
            f"CFPB count is not exact: {relation}"
        )

    if type(count) is not int or count < 0:
        raise RuntimeError(
            "Invalid CFPB complaint count"
        )

    if count >= MAX_SAFE_RECORDS:
        raise RuntimeError(
            "Expected count reached the safety threshold"
        )

    return count

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument(
        "--product",
        default="Credit card",
        choices=["Credit card", "Credit card or prepaid card"],
    )
    args = parser.parse_args()

    target_date = date.fromisoformat(args.date)

    if target_date > datetime.now(timezone.utc).date():
        raise ValueError("Cannot ingest a future date")

    run_id = uuid.uuid4().hex
    output_dir = (
        Path("data/incremental")
        / f"ingest_date={target_date.isoformat()}"
        / f"run_id={run_id}"
    )

    output_dir.mkdir(parents=True, exist_ok=False)

    print("=== INCREMENTAL CFPB EXTRACTION ===")
    print("Date:", target_date)
    print("Product:", args.product)
    print("Run ID:", run_id)

    session = make_session()

    try:
        expected_count = fetch_expected_count(
            session, target_date.isoformat(), args.product
        )

        csv_content, count = fetch_csv(
            session, target_date.isoformat(), args.product
        )

        if count != expected_count:
            raise RuntimeError(
                f"CFPB export count mismatch: "
                f"expected {expected_count}, received {count}"
        )

        csv_path = output_dir / "complaints.csv"
        csv_path.write_bytes(csv_content)

        manifest = {
            "run_id": run_id,
            "ingestion_type": "incremental_csv",
            "status": "extracted_and_validated",
            "source_url": API_URL,
            "requested_date": target_date.isoformat(),
            "requested_product": args.product,
            "record_count": count,
            "expected_record_count": expected_count,
            "count_verification_passed": True,
            "count_verification_method": "cfpb_json_hits_total",
            "column_count": len(EXPECTED_COLUMNS),
            "csv_sha256": hashlib.sha256(csv_content).hexdigest(),
            "csv_size_bytes": len(csv_content),
            "csv_path": str(csv_path),
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
            "mongodb_updated": False,
            "minio_uploaded": False,
        }

        manifest_path = output_dir / "manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )

        print("Records validated:", count)
        print("CSV:", csv_path)
        print("Manifest:", manifest_path)
        print("SHA-256:", manifest["csv_sha256"])
        print("MongoDB modified: No")
        print("MinIO uploaded: No")
        print("INCREMENTAL_EXTRACTION_SUCCESS")

    finally:
        session.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        logging.exception("Incremental extraction failed")
        print(f"INCREMENTAL_EXTRACTION_FAILED: {exc}")
        sys.exit(1)
