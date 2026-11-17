import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio

load_dotenv()

ROOT = Path("data/incremental")
BUCKET = os.getenv("MINIO_BUCKET", "banking-complaints")


def env_first(*names):
    for name in names:
        value = os.getenv(name)
        if value:
            return value
    return None


def connect_minio():
    endpoint = env_first("MINIO_ENDPOINT", "MINIO_HOST") or "localhost:9000"
    endpoint = endpoint.replace("http://", "").replace("https://", "").rstrip("/")

    access_key = env_first(
        "MINIO_ROOT_USER",
        "MINIO_ACCESS_KEY",
        "MINIO_USER",
    )
    secret_key = env_first(
        "MINIO_ROOT_PASSWORD",
        "MINIO_SECRET_KEY",
        "MINIO_PASSWORD",
    )

    if not access_key or not secret_key:
        raise RuntimeError(
            "MinIO credentials were not found in .env. "
            "Check the variable names used by your existing ingestion pipeline."
        )

    client = Minio(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=False,
    )

    if not client.bucket_exists(BUCKET):
        raise RuntimeError(f"MinIO bucket does not exist: {BUCKET}")

    return client


def upload_run(client, manifest_path):
    run_dir = manifest_path.parent
    csv_path = run_dir / "complaints.csv"

    if not csv_path.is_file():
        raise RuntimeError(f"Missing CSV: {csv_path}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    if manifest.get("status") != "extracted_and_validated":
        raise RuntimeError(f"Run is not validated: {run_dir}")

    csv_bytes = csv_path.read_bytes()
    actual_hash = hashlib.sha256(csv_bytes).hexdigest()

    if actual_hash != manifest["csv_sha256"]:
        raise RuntimeError(f"SHA-256 mismatch: {csv_path}")

    if len(csv_bytes) != manifest["csv_size_bytes"]:
        raise RuntimeError(f"CSV size mismatch: {csv_path}")

    run_id = manifest["run_id"]
    ingest_date = manifest["requested_date"]

    product_slug = (
        "credit-card"
        if manifest["requested_product"] == "Credit card"
        else "credit-card-or-prepaid-card"
    )

    prefix = (
        f"raw/cfpb/incremental/"
        f"ingest_date={ingest_date}/"
        f"product={product_slug}/"
        f"run_id={run_id}"
    )

    csv_object = f"{prefix}/complaints.csv"
    manifest_object = f"{prefix}/manifest.json"

    print(f"\nUploading run: {run_id}")
    print(f"Product: {manifest['requested_product']}")
    print(f"Records: {manifest['record_count']}")

    client.fput_object(
        BUCKET,
        csv_object,
        str(csv_path),
        content_type="text/csv",
    )

    csv_stat = client.stat_object(BUCKET, csv_object)

    if csv_stat.size != len(csv_bytes):
        raise RuntimeError("Uploaded CSV size verification failed")

    updated_manifest = {
        **manifest,
        "minio_uploaded": True,
        "minio_bucket": BUCKET,
        "minio_csv_object": csv_object,
        "minio_manifest_object": manifest_object,
    }

    # Create the final manifest in memory before uploading it.
    import io

    manifest_bytes = json.dumps(
        updated_manifest,
        indent=2,
        ensure_ascii=False,
    ).encode("utf-8")

    client.put_object(
        BUCKET,
        manifest_object,
        io.BytesIO(manifest_bytes),
        length=len(manifest_bytes),
        content_type="application/json",
    )

    manifest_stat = client.stat_object(BUCKET, manifest_object)

    if manifest_stat.size != len(manifest_bytes):
        raise RuntimeError("Uploaded manifest size verification failed")

    manifest_path.write_bytes(manifest_bytes)

    print("CSV object:", csv_object)
    print("Manifest object:", manifest_object)
    print("CSV verified: Yes")
    print("Manifest verified: Yes")
    print("MINIO_INCREMENTAL_RUN_SUCCESS")

    return manifest["record_count"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        required=True,
        help="Date of the incremental extraction, YYYY-MM-DD",
    )
    args = parser.parse_args()

    client = connect_minio()

    date_dir = ROOT / f"ingest_date={args.date}"

    if not date_dir.is_dir():
        raise RuntimeError(f"No extraction directory: {date_dir}")

    selection_path = date_dir / "selected_runs.json"

    if not selection_path.is_file():
        raise RuntimeError(
            f"Snapshot selection is missing: {selection_path}"
        )

    selection = json.loads(selection_path.read_text(encoding="utf-8"))

    if selection.get("date") != args.date:
        raise RuntimeError("Snapshot selection date mismatch")

    selected = selection.get("selected_runs", {})
    required = {"Credit card", "Credit card or prepaid card"}

    if set(selected) != required:
        raise RuntimeError("Both product selections are required")

    manifests = []

    for product, run_id in selected.items():
        if not isinstance(run_id, str) or not run_id:
            raise RuntimeError(f"Invalid run ID for {product}")

        manifest_path = date_dir / f"run_id={run_id}" / "manifest.json"

        if not manifest_path.is_file():
            raise RuntimeError(f"Selected manifest missing: {manifest_path}")

        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

        if (
            manifest.get("run_id") != run_id
            or manifest.get("requested_product") != product
            or manifest.get("requested_date") != args.date
        ):
            raise RuntimeError(f"Selected manifest mismatch: {manifest_path}")

        manifests.append(manifest_path)

    total_records = 0

    for manifest_path in manifests:
        total_records += upload_run(client, manifest_path)

    print("\n=== MINIO INCREMENTAL UPLOAD SUMMARY ===")
    print("Runs uploaded:", len(manifests))
    print("Total source records:", total_records)
    print("Bucket:", BUCKET)
    print("MINIO_INCREMENTAL_UPLOAD_SUCCESS")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"MINIO_INCREMENTAL_UPLOAD_FAILED: {exc}")
        sys.exit(1)
