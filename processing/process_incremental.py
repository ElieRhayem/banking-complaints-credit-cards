import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path("/workspace")
TARGET_DATE = os.getenv("INCREMENTAL_DATE", "2026-11-13")
INPUT_ROOT = ROOT / "data" / "incremental" / f"ingest_date={TARGET_DATE}"
OUTPUT = ROOT / "data" / "incremental_processed" / f"ingest_date={TARGET_DATE}"
RULES_PATH = ROOT / "config" / "credit_card_rules.json"

FIELDS = [
    "date_received", "product", "sub_product", "issue", "sub_issue",
    "company_public_response", "company", "state", "zip_code",
    "tags", "submitted_via", "date_sent_to_company",
    "company_response_to_consumer", "timely_response", "complaint_id"
]

SCHEMA = T.StructType([
    T.StructField(name, T.StringType(), True) for name in FIELDS
])


def normalize(column):
    return F.lower(F.trim(F.coalesce(column, F.lit(""))))


def parse_date(column):
    value = F.trim(column)

    return F.coalesce(
        F.to_date(
            F.substring(value, 1, 10),
            "yyyy-MM-dd"
        ),
        F.to_date(value, "MM/dd/yyyy")
    )

def save_parquet(df, folder):
    df.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(str(OUTPUT / folder))


def main():
    with open(RULES_PATH, encoding="utf-8") as f:
        rules = json.load(f)

    selection_path = INPUT_ROOT / "selected_runs.json"

    if not selection_path.is_file():
        raise RuntimeError(
            f"Missing snapshot selection: {selection_path}"
        )

    selection = json.loads(selection_path.read_text(encoding="utf-8"))

    if selection.get("date") != TARGET_DATE:
        raise RuntimeError("Snapshot selection date mismatch")

    selected = selection.get("selected_runs", {})

    required_products = {
        "Credit card",
        "Credit card or prepaid card"
    }

    if not isinstance(selected, dict) or set(selected) != required_products:
        raise RuntimeError("Exactly two product selections are required")

    manifests = []

    for product in sorted(required_products):
        run_id = selected[product]

        if (
            not isinstance(run_id, str)
            or not run_id
            or "/" in run_id
            or "\\" in run_id
        ):
            raise RuntimeError(f"Invalid run ID for {product}")

        manifest_path = INPUT_ROOT / f"run_id={run_id}" / "manifest.json"

        if not manifest_path.is_file():
            raise RuntimeError(
                f"Selected manifest not found: {manifest_path}"
            )

        manifest = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )

        if (
            manifest.get("run_id") != run_id
            or manifest.get("requested_product") != product
            or manifest.get("requested_date") != TARGET_DATE
        ):
            raise RuntimeError(
                f"Selected manifest mismatch: {manifest_path}"
            )

        manifests.append(manifest_path)

    paths = []
    source_expected = 0
    products_seen = set()

    for path in manifests:
        manifest = json.loads(path.read_text(encoding="utf-8"))

        if manifest.get("status") != "extracted_and_validated":
            raise RuntimeError(f"Unvalidated manifest: {path}")

        if not manifest.get("minio_uploaded"):
            raise RuntimeError(f"Run not uploaded to MinIO: {path}")

        if manifest.get("requested_date") != TARGET_DATE:
            raise RuntimeError(f"Date mismatch: {path}")

        product = manifest["requested_product"]

        if product in products_seen:
            raise RuntimeError(
                f"Multiple runs for the same product: {product}. "
                "Select one validated snapshot per product."
            )

        products_seen.add(product)

        csv_path = path.parent / "complaints.csv"
        if not csv_path.is_file():
            raise RuntimeError(f"Missing CSV: {csv_path}")

        import hashlib
        content = csv_path.read_bytes()

        if hashlib.sha256(content).hexdigest() != manifest["csv_sha256"]:
            raise RuntimeError(f"Checksum mismatch: {csv_path}")

        paths.append(str(csv_path))
        source_expected += manifest["record_count"]

    required_products = {
        "Credit card",
        "Credit card or prepaid card"
    }

    if products_seen != required_products:
        raise RuntimeError(
            f"Expected both product categories, found: {products_seen}"
        )

    spark = (
        SparkSession.builder
        .appName("CreditCards-Incremental-Processing")
        .master("local[4]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        raw = (
            spark.read
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .option("enforceSchema", "true")
            .schema(SCHEMA)
            .csv(paths)
        )

        source_count = raw.count()

        if source_count != source_expected:
            raise RuntimeError(
                f"Source mismatch: {source_count} != {source_expected}"
            )

        product_norm = normalize(F.col("product"))
        subproduct_norm = normalize(F.col("sub_product"))

        allowed = (
            product_norm.isin(rules["legacy_products"])
            |
            (
                (product_norm == rules["mixed_product"])
                &
                subproduct_norm.isin(
                    rules["mixed_product_allowed_subproducts"]
                )
            )
        )

        candidates = (
            raw.filter(allowed)
            .withColumn("product_normalized", product_norm)
            .withColumn("sub_product_normalized", subproduct_norm)
        )

        for name in FIELDS:
            trimmed = F.trim(F.col(name))
            candidates = candidates.withColumn(
                name,
                F.when(F.length(trimmed) == 0, F.lit(None))
                .otherwise(trimmed)
            )

        candidates = (
            candidates
            .withColumn(
                "received_date", parse_date(F.col("date_received"))
            )
            .withColumn(
                "sent_date", parse_date(F.col("date_sent_to_company"))
            )
            .withColumn(
                "complaint_id_clean", F.trim(F.col("complaint_id"))
            )
            .withColumn(
                "timely_response_normalized",
                F.when(
                    normalize(F.col("timely_response"))
                    .isin("yes", "y", "true"),
                    F.lit("Yes")
                ).when(
                    normalize(F.col("timely_response"))
                    .isin("no", "n", "false"),
                    F.lit("No")
                ).otherwise(F.lit("Unknown"))
            )
        )

        max_date = F.date_add(
            F.current_date(), rules["max_future_days"]
        )

        valid_id = F.col("complaint_id_clean").rlike(r"^[0-9]+$")

        valid_date = (
            F.col("received_date").isNotNull()
            & (F.col("received_date") <= max_date)
            & (
                F.col("received_date")
                >= F.lit("2011-01-01").cast("date")
            )
        )

        candidates = candidates.withColumn(
            "rejection_reason",
            F.when(
                ~valid_id | F.col("complaint_id_clean").isNull(),
                F.lit("invalid_complaint_id")
            ).when(
                ~valid_date,
                F.lit("invalid_received_date")
            )
        )

        candidate_count = candidates.count()

        rejected = candidates.filter(
            F.col("rejection_reason").isNotNull()
        )

        rejected_count = rejected.count()

        valid = candidates.filter(
            F.col("rejection_reason").isNull()
        )

        source_hash = F.sha2(
            F.to_json(F.struct(*[F.col(c) for c in FIELDS])),
            256
        )

        valid = valid.withColumn(
            "source_record_hash", source_hash
        )

        ordering = Window.partitionBy(
            "complaint_id_clean"
        ).orderBy(
            F.col("received_date").desc_nulls_last(),
            F.col("sent_date").desc_nulls_last(),
            F.col("source_record_hash").asc()
        )

        ranked = valid.withColumn(
            "duplicate_rank",
            F.row_number().over(ordering)
        )

        duplicates = ranked.filter(F.col("duplicate_rank") > 1)
        duplicate_count = duplicates.count()

        curated = ranked.filter(F.col("duplicate_rank") == 1)

        curated = (
            curated
            .withColumn("complaint_id", F.col("complaint_id_clean"))
            .withColumn("year", F.year("received_date"))
            .withColumn("month", F.month("received_date"))
            .withColumn(
                "year_month",
                F.date_format("received_date", "yyyy-MM")
            )
            .withColumn(
                "receipt_to_company_days",
                F.when(
                    F.col("sent_date").isNotNull()
                    & (F.col("sent_date") >= F.col("received_date"))
                    & (F.col("sent_date") <= max_date),
                    F.datediff("sent_date", "received_date")
                )
            )
            .withColumn(
                "suspicious_date_flag",
                F.col("sent_date").isNotNull()
                & (
                    (F.col("sent_date") < F.col("received_date"))
                    | (F.col("sent_date") > max_date)
                )
            )
            .withColumn(
                "unknown_timeliness_flag",
                F.col("timely_response_normalized") == "Unknown"
            )
            .withColumn(
                "missing_issue_flag",
                F.col("issue").isNull()
            )
        )

        curated_count = curated.count()

        suspicious = curated.filter(
            F.col("suspicious_date_flag")
            | F.col("unknown_timeliness_flag")
            | F.col("missing_issue_flag")
        )

        suspicious_count = suspicious.count()
        non_domain_count = source_count - candidate_count

        if source_count != non_domain_count + candidate_count:
            raise RuntimeError("Source reconciliation failed")

        if candidate_count != (
            rejected_count + duplicate_count + curated_count
        ):
            raise RuntimeError("Domain reconciliation failed")

        OUTPUT.mkdir(parents=True, exist_ok=True)

        save_parquet(curated, "curated")
        save_parquet(rejected, "rejected")
        save_parquet(duplicates, "duplicates")
        save_parquet(suspicious, "suspicious")

        quality = {
            "ingestion_type": "incremental",
            "requested_date": TARGET_DATE,
            "source_run_ids": [
                json.loads(p.read_text(encoding="utf-8"))["run_id"]
                for p in manifests
            ],
            "rules_version": rules["quality_rules_version"],
            "source_count": source_count,
            "non_domain_count": non_domain_count,
            "domain_candidate_count": candidate_count,
            "rejected_count": rejected_count,
            "duplicate_count": duplicate_count,
            "curated_count": curated_count,
            "suspicious_count": suspicious_count,
            "reconciliation_passed": True,
            "mongodb_updated": False,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
            "output_path": str(OUTPUT)
        }

        (OUTPUT / "quality_report.json").write_text(
            json.dumps(quality, indent=2),
            encoding="utf-8"
        )

        print("\n=== INCREMENTAL RECONCILIATION ===")
        print(json.dumps(quality, indent=2))
        print("\nINCREMENTAL_PROCESSING_SUCCESS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
