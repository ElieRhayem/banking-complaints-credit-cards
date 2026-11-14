
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


DEFAULT_PATH = (
    "/workspace/data/downloads/"
    "ede9a58571874947b68f1f81859d2a70/"
    "complaints.csv"
)

CSV_PATH = os.getenv(
    "CFPB_CSV_PATH",
    DEFAULT_PATH,
)


def main():
    spark = (
        SparkSession.builder
        .appName("CreditCards-Historical-Inspection")
        .master("local[4]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.files.maxPartitionBytes", "67108864")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n=== HISTORICAL SOURCE ===")
        print("Input:", CSV_PATH)

        df = (
            spark.read
            .option("header", "true")
            .option("multiLine", "false")
            .option("mode", "PERMISSIVE")
            .option("encoding", "UTF-8")
            .schema(
                "date_received STRING, "
                "product STRING, "
                "sub_product STRING, "
                "issue STRING, "
                "sub_issue STRING, "
                "company_public_response STRING, "
                "company STRING, "
                "state STRING, "
                "zip_code STRING, "
                "tags STRING, "
                "submitted_via STRING, "
                "date_sent_to_company STRING, "
                "company_response_to_consumer STRING, "
                "timely_response STRING, "
                "complaint_id STRING"
            )
            .csv(CSV_PATH)
        )

        print("\n=== SCHEMA ===")
        df.printSchema()

        print("\n=== PRODUCT VALUES ===")

        (
            df.groupBy("product")
            .agg(F.count("*").alias("complaints"))
            .orderBy(F.desc("complaints"))
            .show(100, truncate=False)
        )

        print("\n=== CREDIT CARD CANDIDATES ===")

        (
            df.filter(
                F.lower(
                    F.coalesce(
                        F.col("product"),
                        F.lit("")
                    )
                ).contains("credit card")
            )
            .groupBy("product")
            .count()
            .orderBy(F.desc("count"))
            .show(30, truncate=False)
        )

        print("\nHISTORICAL_INSPECTION_SUCCESS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
