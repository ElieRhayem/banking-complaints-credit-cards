
import json
import os
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio


ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

SOURCE_RUN_ID = (
    "ede9a58571874947b68f1f81859d2a70"
)

LOCAL_DIR = (
    ROOT / "data" / "processed" / SOURCE_RUN_ID
)

BUCKET = os.getenv(
    "MINIO_BUCKET", "banking-complaints"
)

client = Minio(
    os.getenv("MINIO_ENDPOINT", "localhost:9000"),
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=(
        os.getenv("MINIO_SECURE", "false").lower()
        == "true"
    ),
)


def upload_directory(local_directory, object_prefix):
    uploaded = 0

    for path in sorted(local_directory.rglob("*")):
        if not path.is_file():
            continue

        # Spark marker and checksum files are not
        # necessary for downstream Parquet reads.
        if path.name.startswith("."):
            continue

        if path.name == "_SUCCESS":
            continue

        if path.name.endswith(".crc"):
            continue

        relative = path.relative_to(
            local_directory
        ).as_posix()

        object_name = (
            f"{object_prefix}/{relative}"
        )

        if path.suffix == ".parquet":
            content_type = "application/octet-stream"
        elif path.suffix == ".json":
            content_type = "application/json"
        else:
            content_type = "application/octet-stream"

        client.fput_object(
            BUCKET,
            object_name,
            str(path),
            content_type=content_type,
        )

        print("Uploaded:", object_name)
        uploaded += 1

    return uploaded


def main():
    report_path = LOCAL_DIR / "quality_report.json"

    if not report_path.is_file():
        raise FileNotFoundError(
            "Quality report missing. Run Spark first."
        )

    with open(
        report_path, encoding="utf-8"
    ) as file:
        report = json.load(file)

    if not report.get("reconciliation_passed"):
        raise RuntimeError(
            "Cannot upload failed reconciliation"
        )

    if report.get("source_run_id") != SOURCE_RUN_ID:
        raise RuntimeError(
            "Unexpected source run ID"
        )

    if not client.bucket_exists(BUCKET):
        raise RuntimeError(
            f"MinIO bucket not found: {BUCKET}"
        )

    prefix = (
        "curated/cfpb/"
        "domain=credit-cards/"
        f"source_run_id={SOURCE_RUN_ID}"
    )

    count = upload_directory(
        LOCAL_DIR, prefix
    )

    if count == 0:
        raise RuntimeError(
            "No processed files were uploaded"
        )

    print("Uploaded file count:", count)
    print("Destination:", f"{BUCKET}/{prefix}")
    print("PROCESSED_UPLOAD_SUCCESS")


if __name__ == "__main__":
    main()
