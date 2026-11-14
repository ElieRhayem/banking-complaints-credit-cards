
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CSV_PATH = (
    "/workspace/data/downloads/"
    "ede9a58571874947b68f1f81859d2a70/"
    "complaints.csv"
)

COLUMNS = [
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


def main():
    spark = (
        SparkSession.builder
        .appName("CreditCards-Subproduct-Inspection")
        .master("local[4]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        schema = ", ".join(
            f"{column} STRING" for column in COLUMNS
        )

        df = (
            spark.read
            .option("header", "true")
            .schema(schema)
            .csv(CSV_PATH)
        )

        print("\n=== MIXED PRODUCT SUB-PRODUCTS ===")

        (
            df.filter(
                F.col("product")
                == "Credit card or prepaid card"
            )
            .groupBy("sub_product")
            .count()
            .orderBy(F.desc("count"))
            .show(100, truncate=False)
        )

        print("\n=== LEGACY CREDIT CARD SUB-PRODUCTS ===")

        (
            df.filter(F.col("product") == "Credit card")
            .groupBy("sub_product")
            .count()
            .orderBy(F.desc("count"))
            .show(100, truncate=False)
        )

        print("SUBPRODUCT_INSPECTION_SUCCESS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
