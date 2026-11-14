
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


ROOT = Path("/workspace")

SOURCE_RUN_ID = (
    "ede9a58571874947b68f1f81859d2a70"
)

DEFAULT_CSV = (
    ROOT / "data" / "downloads"
    / SOURCE_RUN_ID / "complaints.csv"
)

CSV_PATH = os.getenv(
    "CFPB_CSV_PATH", str(DEFAULT_CSV)
)

OUTPUT = ROOT / "data" / "processed" / SOURCE_RUN_ID
RULES_PATH = ROOT / "config" / "credit_card_rules.json"

EXPECTED_SOURCE_ROWS = 18_699_649

FIELDS = [
    "date_received",
    "product",
    "sub_product",
    "issue",
    "sub_issue",
    "company_public_response",
    "company",
    "state",
    "zip_code",
    "tags",
    "submitted_via",
    "date_sent_to_company",
    "company_response_to_consumer",
    "timely_response",
    "complaint_id",
]

SCHEMA = T.StructType([
    T.StructField(name, T.StringType(), True)
    for name in FIELDS
])


def normalize(value):
    return F.lower(F.trim(F.coalesce(
        value, F.lit("")
    )))


def parse_date(column):
    return F.coalesce(
        F.to_date(column, "MM/dd/yyyy"),
        F.to_date(column, "yyyy-MM-dd"),
    )


def write_parquet(df, folder):
    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(OUTPUT / folder))
    )


def main():
    with open(RULES_PATH, encoding="utf-8") as file:
        rules = json.load(file)

    spark = (
        SparkSession.builder
        .appName("CreditCards-Historical-Processing")
        .master("local[4]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.files.maxPartitionBytes", "67108864")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    started_at = datetime.now(
        timezone.utc
    ).isoformat()

    try:
        print("\n=== READING HISTORICAL CSV ===")

        raw = (
            spark.read
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .option("enforceSchema", "true")
            .schema(SCHEMA)
            .csv(CSV_PATH)
        )

        # A separate count validates the full source.
        source_count = raw.count()

        if source_count != EXPECTED_SOURCE_ROWS:
            raise RuntimeError(
                "Historical source count mismatch: "
                f"expected {EXPECTED_SOURCE_ROWS}, "
                f"got {source_count}"
            )

        print("Source records:", source_count)

        product_norm = normalize(F.col("product"))
        subproduct_norm = normalize(F.col("sub_product"))

        legacy = product_norm.isin(
            rules["legacy_products"]
        )

        mixed = (
            (product_norm == rules["mixed_product"])
            & subproduct_norm.isin(
                rules["mixed_product_allowed_subproducts"]
            )
        )

        candidates = (
            raw.filter(legacy | mixed)
            .withColumn(
                "product_normalized", product_norm
            )
            .withColumn(
                "sub_product_normalized",
                subproduct_norm
            )
        )

        # Trim text fields, keeping their original
        # names for compatibility with downstream code.
        for name in FIELDS:
            candidates = candidates.withColumn(
                name,
                F.when(
                    F.length(F.trim(F.col(name))) == 0,
                    F.lit(None)
                ).otherwise(F.trim(F.col(name)))
            )

        candidates = (
            candidates
            .withColumn(
                "received_date",
                parse_date(F.col("date_received"))
            )
            .withColumn(
                "sent_date",
                parse_date(
                    F.col("date_sent_to_company")
                )
            )
            .withColumn(
                "complaint_id_clean",
                F.trim(F.col("complaint_id"))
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

        today = F.current_date()
        max_date = F.date_add(
            today, rules["max_future_days"]
        )

        valid_id = (
            F.col("complaint_id_clean").rlike(
                r"^[0-9]+$"
            )
        )

        valid_received = (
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
                ~valid_id | F.col(
                    "complaint_id_clean"
                ).isNull(),
                F.lit("invalid_complaint_id")
            ).when(
                ~valid_received,
                F.lit("invalid_received_date")
            )
        )

        candidates = candidates.persist(
            StorageLevel.DISK_ONLY
        )

        candidate_count = candidates.count()

        rejected = candidates.filter(
            F.col("rejection_reason").isNotNull()
        )

        rejected_count = rejected.count()

        valid = candidates.filter(
            F.col("rejection_reason").isNull()
        )

        # A deterministic tie-breaker:
        # latest valid receipt date, latest sent date,
        # then stable hash of all source fields.
        source_hash = F.sha2(
            F.to_json(F.struct(*[
                F.col(c) for c in FIELDS
            ])),
            256
        )

        valid = valid.withColumn(
            "source_record_hash", source_hash
        )

        order = Window.partitionBy(
            "complaint_id_clean"
        ).orderBy(
            F.col("received_date").desc_nulls_last(),
            F.col("sent_date").desc_nulls_last(),
            F.col("source_record_hash").asc()
        )

        ranked = valid.withColumn(
            "duplicate_rank",
            F.row_number().over(order)
        )

        duplicates = ranked.filter(
            F.col("duplicate_rank") > 1
        )

        duplicate_count = duplicates.count()

        curated = ranked.filter(
            F.col("duplicate_rank") == 1
        )

        curated = (
            curated
            .withColumn(
                "complaint_id",
                F.col("complaint_id_clean")
            )
            .withColumn(
                "year", F.year("received_date")
            )
            .withColumn(
                "month", F.month("received_date")
            )
            .withColumn(
                "year_month",
                F.date_format(
                    "received_date", "yyyy-MM"
                )
            )
            .withColumn(
                "receipt_to_company_days",
                F.when(
                    F.col("sent_date").isNotNull()
                    & (F.col("sent_date") >= F.col("received_date"))
                    & (F.col("sent_date") <= max_date),
                    F.datediff(
                        "sent_date", "received_date"
                    )
                )
            )
            .withColumn(
                "suspicious_date_flag",
                (
                    F.col("sent_date").isNotNull()
                    & (
                        (F.col("sent_date")
                         < F.col("received_date"))
                        | (F.col("sent_date") > max_date)
                    )
                )
            )
            .withColumn(
                "unknown_timeliness_flag",
                F.col(
                    "timely_response_normalized"
                ) == "Unknown"
            )
            .withColumn(
                "missing_issue_flag",
                F.col("issue").isNull()
            )
        )

        curated = curated.persist(
            StorageLevel.DISK_ONLY
        )

        curated_count = curated.count()

        suspicious_count = curated.filter(
            F.col("suspicious_date_flag")
            | F.col("unknown_timeliness_flag")
            | F.col("missing_issue_flag")
        ).count()

        print("\n=== RECONCILIATION ===")
        print("Source:", source_count)
        print("Domain candidates:", candidate_count)
        print("Rejected:", rejected_count)
        print("Duplicates:", duplicate_count)
        print("Curated:", curated_count)
        print("Suspicious:", suspicious_count)

        assert (
            candidate_count
            == rejected_count
            + duplicate_count
            + curated_count
        ), "Domain reconciliation failed"

        assert (
            curated_count > 0
        ), "No curated credit card complaints"

        # Build analytical aggregates.
        monthly = (
            curated.groupBy("year_month")
            .agg(
                F.count("*").alias("complaint_count")
            )
            .orderBy("year_month")
        )

        issues = (
            curated.groupBy("issue", "sub_issue")
            .agg(
                F.count("*").alias("complaint_count")
            )
        )

        companies = (
            curated.groupBy("company")
            .agg(
                F.count("*").alias("complaint_count")
            )
        )

        states = (
            curated.groupBy("state")
            .agg(
                F.count("*").alias("complaint_count")
            )
        )

        channels = (
            curated.groupBy("submitted_via")
            .agg(
                F.count("*").alias("complaint_count")
            )
        )

        responses = (
            curated.groupBy(
                "company_response_to_consumer",
                "timely_response_normalized"
            )
            .agg(
                F.count("*").alias("complaint_count")
            )
        )

        print("\n=== WRITING PARQUET ===")

        OUTPUT.mkdir(parents=True, exist_ok=True)

        write_parquet(curated, "curated")
        write_parquet(rejected, "rejected")
        write_parquet(duplicates, "duplicates")

        write_parquet(
            curated.filter(
                F.col("suspicious_date_flag")
                | F.col("unknown_timeliness_flag")
                | F.col("missing_issue_flag")
            ),
            "suspicious"
        )

        write_parquet(monthly, "aggregates/monthly")
        write_parquet(issues, "aggregates/issues")
        write_parquet(companies, "aggregates/companies")
        write_parquet(states, "aggregates/states")
        write_parquet(channels, "aggregates/channels")
        write_parquet(responses, "aggregates/responses")

        quality = {
            "source_run_id": SOURCE_RUN_ID,
            "domain": rules["domain"],
            "rules_version": rules["quality_rules_version"],
            "started_at_utc": started_at,
            "completed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "source_count": source_count,
            "non_domain_count": (
                source_count - candidate_count
            ),
            "domain_candidate_count": candidate_count,
            "rejected_count": rejected_count,
            "duplicate_count": duplicate_count,
            "curated_count": curated_count,
            "suspicious_count": suspicious_count,
            "reconciliation_passed": True,
            "suspicious_records_retained": True,
            "output_path": str(OUTPUT),
        }

        with open(
            OUTPUT / "quality_report.json",
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(quality, file, indent=2)

        print("\n=== QUALITY REPORT ===")
        print(json.dumps(quality, indent=2))

        print("\nCREDIT_CARD_PROCESSING_SUCCESS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
