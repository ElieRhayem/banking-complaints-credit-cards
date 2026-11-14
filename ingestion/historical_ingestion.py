
import csv
import hashlib
import json
import logging
import os
import shutil
import sys
import uuid
import zipfile

from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from minio import Minio
from minio.error import S3Error
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# --------------------------------------------------
# Configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")


SOURCE_URL = os.getenv(
    "CFPB_HISTORICAL_URL",
    "https://files.consumerfinance.gov/ccdb/complaints.csv.zip",
)

DOWNLOAD_DIR = PROJECT_ROOT / os.getenv(
    "CFPB_DOWNLOAD_DIR", "data/downloads"
)

LOCAL_ZIP = DOWNLOAD_DIR / "complaints.csv.zip"


MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT", "localhost:9000"
)

MINIO_USER = os.getenv("MINIO_ROOT_USER")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")
MINIO_BUCKET = os.getenv(
    "MINIO_BUCKET", "banking-complaints"
)

MINIO_SECURE = (
    os.getenv("MINIO_SECURE", "false").lower() == "true"
)

if not MINIO_USER or not MINIO_PASSWORD:
    raise RuntimeError(
        "Missing MinIO credentials in .env"
    )


# --------------------------------------------------
# Logging
# --------------------------------------------------

LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            LOG_DIR / "historical_ingestion.log",
            encoding="utf-8",
        ),
    ],
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# Utilities
# --------------------------------------------------

def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path):
    digest = hashlib.sha256()

    with open(path, "rb") as file:
        for chunk in iter(
            lambda: file.read(8 * 1024 * 1024), b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def make_http_session():
    session = requests.Session()

    retry = Retry(
        total=4,
        connect=4,
        read=4,
        backoff_factor=2,
        status_forcelist=[
            429, 500, 502, 503, 504
        ],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )

    adapter = HTTPAdapter(max_retries=retry)

    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return session


# --------------------------------------------------
# Historical download
# --------------------------------------------------

def download_historical_zip(destination):
    logger.info("Downloading historical CFPB archive")

    session = make_http_session()

    temporary = destination.with_suffix(".zip.part")

    try:
        with session.get(
            SOURCE_URL,
            stream=True,
            timeout=(30, 180),
        ) as response:

            response.raise_for_status()

            with open(temporary, "wb") as output:
                for chunk in response.iter_content(
                    chunk_size=8 * 1024 * 1024
                ):
                    if chunk:
                        output.write(chunk)

        if not zipfile.is_zipfile(temporary):
            raise ValueError(
                "Downloaded file is not a valid ZIP"
            )

        temporary.replace(destination)

        logger.info(
            "Download complete: %s bytes",
            destination.stat().st_size,
        )

    finally:
        session.close()


# --------------------------------------------------
# CSV extraction and validation
# --------------------------------------------------

def extract_csv(zip_path, output_path):
    logger.info("Inspecting ZIP archive")

    with zipfile.ZipFile(zip_path) as archive:

        csv_members = [
            item for item in archive.infolist()
            if not item.is_dir()
            and item.filename.lower().endswith(".csv")
        ]

        if len(csv_members) != 1:
            raise ValueError(
                "Expected exactly one CSV inside ZIP; "
                f"found {len(csv_members)}"
            )

        member = csv_members[0]

        logger.info(
            "Extracting CSV: %s", member.filename
        )

        with archive.open(member) as source:
            with open(output_path, "wb") as target:
                shutil.copyfileobj(
                    source, target,
                    length=8 * 1024 * 1024,
                )

    return member.filename


def inspect_csv(csv_path):
    logger.info("Counting CSV records")

    count = 0

    with open(
        csv_path,
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as file:

        reader = csv.reader(file)

        header = next(reader)

        if "Complaint ID" not in header:
            raise ValueError(
                "Expected Complaint ID column missing"
            )

        for _ in reader:
            count += 1

            if count % 1_000_000 == 0:
                logger.info(
                    "Counted %s records", count
                )

    return count, header


# --------------------------------------------------
# MinIO
# --------------------------------------------------

def get_minio_client():
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_USER,
        secret_key=MINIO_PASSWORD,
        secure=MINIO_SECURE,
    )

    if not client.bucket_exists(MINIO_BUCKET):
        logger.info(
            "Creating bucket: %s", MINIO_BUCKET
        )
        client.make_bucket(MINIO_BUCKET)

    return client


def upload_file(client, local_path, object_name):
    logger.info("Uploading: %s", object_name)

    if local_path.suffix.lower() == ".json":
        content_type = "application/json"
    elif local_path.suffix.lower() == ".zip":
        content_type = "application/zip"
    else:
        content_type = "text/csv"

    client.fput_object(
        MINIO_BUCKET,
        object_name,
        str(local_path),
        content_type=content_type,
    )

    logger.info("Upload complete: %s", object_name)


# --------------------------------------------------
# Main pipeline
# --------------------------------------------------

def main():
    run_id = uuid.uuid4().hex
    started_at = utc_now()
    ingest_date = datetime.now(
        timezone.utc
    ).strftime("%Y-%m-%d")

    run_dir = DOWNLOAD_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=False)

    zip_path = run_dir / "complaints.csv.zip"
    csv_path = run_dir / "complaints.csv"
    manifest_path = run_dir / "manifest.json"

    prefix = (
        f"raw/cfpb/full_load/"
        f"ingest_date={ingest_date}/"
        f"run_id={run_id}"
    )

    logger.info("Run ID: %s", run_id)
    logger.info("Started: %s", started_at)

    try:
        if LOCAL_ZIP.is_file():
            logger.info(
                "Using existing local CFPB archive: %s",
                LOCAL_ZIP
            )

            if not zipfile.is_zipfile(LOCAL_ZIP):
                raise ValueError("Local archive is not a valid ZIP")

            shutil.copy2(LOCAL_ZIP, zip_path)
            source_method = "local_archive"

        else:
            logger.info("No local archive found; downloading from CFPB")

            download_historical_zip(zip_path)
            source_method = "official_download"

        original_csv_name = extract_csv(
            zip_path, csv_path
        )

        record_count, columns = inspect_csv(
            csv_path
        )

        zip_checksum = sha256_file(zip_path)
        csv_checksum = sha256_file(csv_path)

        client = get_minio_client()

        zip_object = f"{prefix}/complaints.csv.zip"
        csv_object = f"{prefix}/complaints.csv"
        manifest_object = f"{prefix}/manifest.json"

        upload_file(
            client, zip_path, zip_object
        )

        upload_file(
            client, csv_path, csv_object
        )

        manifest = {
            "run_id": run_id,
            "run_type": "historical_full_load",
            "status": "success",
            "source_url": SOURCE_URL,
            "source_method": source_method,
            "local_archive_path": (
                str(LOCAL_ZIP.relative_to(PROJECT_ROOT))
                if source_method == "local_archive"
                else None
            ),
            "started_at_utc": started_at,
            "completed_at_utc": utc_now(),
            "ingest_date": ingest_date,
            "original_csv_member": original_csv_name,
            "record_count": record_count,
            "column_count": len(columns),
            "columns": columns,
            "zip_size_bytes": zip_path.stat().st_size,
            "csv_size_bytes": csv_path.stat().st_size,
            "zip_sha256": zip_checksum,
            "csv_sha256": csv_checksum,
            "bucket": MINIO_BUCKET,
            "zip_object": zip_object,
            "csv_object": csv_object,
            "manifest_object": manifest_object,
        }

        with open(
            manifest_path, "w", encoding="utf-8"
        ) as file:
            json.dump(
                manifest, file,
                indent=2,
                ensure_ascii=False,
            )

        upload_file(
            client, manifest_path, manifest_object
        )

        logger.info(
            "SUCCESS: %s complaints ingested",
            record_count,
        )

        logger.info(
            "Manifest: %s", manifest_object
        )

    except (
        requests.RequestException,
        zipfile.BadZipFile,
        OSError,
        S3Error,
        ValueError,
    ):
        logger.exception(
            "Historical ingestion failed"
        )
        raise


if __name__ == "__main__":
    main()
