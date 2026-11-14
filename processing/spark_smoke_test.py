
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("CreditCards-Spark-SmokeTest")
        .master("local[4]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        data = [
            (1, "Credit card"),
            (2, "Credit card"),
            (3, "Checking or savings account"),
        ]

        df = spark.createDataFrame(
            data,
            ["complaint_id", "product"],
        )

        print("\n=== SPARK SMOKE TEST ===")

        print("Spark version:", spark.version)

        print("Total rows:", df.count())

        print("\nProduct distribution:")
        (
            df.groupBy("product")
            .agg(F.count("*").alias("count"))
            .orderBy(F.desc("count"))
            .show(truncate=False)
        )

        assert df.count() == 3

        print("SPARK_SMOKE_TEST_SUCCESS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
