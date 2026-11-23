
import sys
import unittest
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "processing"))

from quality_checks import (
    add_rejection_reason,
    add_state_quality_flag,
)

class TestProductionQualityGate(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[1]")
            .appName("ProductionQualityGateTests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_rejection_rules(self):
        future_date = (
            date.today() + timedelta(days=3)
        ).isoformat()

        records = [
            ("100001", "2026-11-13", None),
            (None, "2026-11-13", "invalid_complaint_id"),
            ("ABC123", "2026-11-13", "invalid_complaint_id"),
            ("", "2026-11-13", "invalid_complaint_id"),
            ("100002", None, "invalid_received_date"),
            ("100003", "2010-12-31", "invalid_received_date"),
            ("100004", future_date, "invalid_received_date"),
            ("100005", "2024-02-29", None),
        ]

        schema = T.StructType([
            T.StructField(
                "complaint_id_clean", T.StringType(), True
            ),
            T.StructField(
                "date_string", T.StringType(), True
            ),
            T.StructField(
                "expected", T.StringType(), True
            ),
        ])

        df = self.spark.createDataFrame(records, schema)

        from pyspark.sql import functions as F

        df = df.withColumn(
            "received_date",
            F.to_date(F.col("date_string")),
        )

        result = add_rejection_reason(
            df,
            max_future_days=1,
        ).collect()

        for row in result:
            with self.subTest(
                complaint_id=row["complaint_id_clean"],
                received_date=row["date_string"],
            ):
                self.assertEqual(
                    row["rejection_reason"],
                    row["expected"],
                )



    def test_state_quality_flags(self):
        records = [
            ("NY", "valid"),
            ("CA", "valid"),
            ("DC", "valid"),
            ("PR", "valid"),
            ("GU", "valid"),
            ("VI", "valid"),
            ("AS", "valid"),
            ("MP", "valid"),
            ("ny", "valid"),
            (" CA ", "valid"),
            ("XX", "invalid"),
            ("ZZ", "invalid"),
            ("California", "invalid"),
            ("", "missing"),
            ("   ", "missing"),
            (None, "missing"),
        ]

        schema = T.StructType([
            T.StructField("state", T.StringType(), True),
            T.StructField("expected", T.StringType(), False),
        ])

        df = self.spark.createDataFrame(records, schema)

        result = add_state_quality_flag(df).collect()

        self.assertEqual(len(result), len(records))

        for row in result:
            with self.subTest(state=row["state"]):
                self.assertEqual(
                    row["state_quality_status"],
                    row["expected"],
                )

if __name__ == "__main__":
    unittest.main(verbosity=2)
