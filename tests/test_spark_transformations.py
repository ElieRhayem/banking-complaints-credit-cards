
import importlib.util
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[1]

PROCESSING_FILE = (
    ROOT / "processing" / "process_credit_cards.py"
)


def load_processing_module():
    spec = importlib.util.spec_from_file_location(
        "historical_processing",
        PROCESSING_FILE,
    )

    if spec is None or spec.loader is None:
        raise RuntimeError(
            f"Cannot load processing module: {PROCESSING_FILE}"
        )

    module = importlib.util.module_from_spec(spec)
    import sys
    sys.path.insert(
        0,
        str(Path(__file__).resolve().parents[1] / "processing"),
    )
    spec.loader.exec_module(module)

    return module


class TestSparkTransformations(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.processing = load_processing_module()

        cls.spark = (
            SparkSession.builder
            .master("local[1]")
            .appName("CreditCardTransformationTests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_normalize_text(self):
        values = [
            ("  CREDIT CARD  ", "credit card"),
            ("  Yes ", "yes"),
            ("No", "no"),
            ("   ", ""),
            (None, ""),
        ]

        df = self.spark.createDataFrame(
            values,
            ["input", "expected"],
        )

        result = (
            df.withColumn(
                "actual",
                self.processing.normalize(F.col("input")),
            )
            .collect()
        )

        for row in result:
            with self.subTest(input=row["input"]):
                self.assertEqual(
                    row["actual"],
                    row["expected"],
                )

    def test_parse_date_formats(self):
        values = [
            ("11/13/2026", "2026-11-13"),
            ("2026-11-13", "2026-11-13"),
            ("02/29/2024", "2024-02-29"),
            ("invalid-date", None),
            ("", None),
            (None, None),
        ]

        df = self.spark.createDataFrame(
            values,
            ["input", "expected"],
        )

        result = (
            df.withColumn(
                "parsed",
                self.processing.parse_date(F.col("input")),
            )
            .collect()
        )

        for row in result:
            with self.subTest(input=row["input"]):
                actual = (
                    row["parsed"].isoformat()
                    if row["parsed"] is not None
                    else None
                )

                self.assertEqual(
                    actual,
                    row["expected"],
                )

    def test_numeric_complaint_ids(self):
        values = [
            ("123456", True),
            ("000123", True),
            ("TEST-001", False),
            ("123A", False),
            ("", False),
            (None, False),
        ]

        df = self.spark.createDataFrame(
            values,
            ["complaint_id", "expected"],
        )

        result = (
            df.withColumn(
                "valid",
                F.coalesce(
                    F.trim(
                        F.col("complaint_id")
                    ).rlike(r"^[0-9]+$"),
                    F.lit(False),
                ),
            )
            .collect()
        )

        for row in result:
            with self.subTest(id=row["complaint_id"]):
                self.assertEqual(
                    row["valid"],
                    row["expected"],
                )

    def test_timeliness_normalization(self):
        values = [
            ("Yes", "Yes"),
            (" y ", "Yes"),
            ("TRUE", "Yes"),
            ("No", "No"),
            (" n ", "No"),
            ("false", "No"),
            ("Unknown", "Unknown"),
            ("", "Unknown"),
            (None, "Unknown"),
        ]

        df = self.spark.createDataFrame(
            values,
            ["input", "expected"],
        )

        normalized = self.processing.normalize(
            F.col("input")
        )

        result = (
            df.withColumn(
                "actual",
                F.when(
                    normalized.isin("yes", "y", "true"),
                    F.lit("Yes"),
                ).when(
                    normalized.isin("no", "n", "false"),
                    F.lit("No"),
                ).otherwise(F.lit("Unknown")),
            )
            .collect()
        )

        for row in result:
            with self.subTest(input=row["input"]):
                self.assertEqual(
                    row["actual"],
                    row["expected"],
                )


    def test_credit_card_domain_eligibility(self):
        import json

        rules = json.loads(
            (ROOT / "config" / "credit_card_rules.json")
            .read_text(encoding="utf-8")
        )

        cases = [
            ("Credit card", None, True),
            (" CREDIT CARD ", None, True),
            (
                "Credit card or prepaid card",
                "General-purpose credit card or charge card",
                True,
            ),
            (
                "Credit card or prepaid card",
                "Store credit card",
                True,
            ),
            (
                "Credit card or prepaid card",
                "General-purpose prepaid card",
                False,
            ),
            ("Mortgage", None, False),
            ("Credit card or prepaid card", None, False),
        ]

        df = self.spark.createDataFrame(
            cases,
            ["product", "sub_product", "expected"],
        )

        product = self.processing.normalize(F.col("product"))
        subproduct = self.processing.normalize(
            F.col("sub_product")
        )

        allowed = (
            product.isin(rules["legacy_products"])
            |
            (
                (product == rules["mixed_product"])
                & subproduct.isin(
                    rules["mixed_product_allowed_subproducts"]
                )
            )
        )

        rows = df.withColumn("allowed", allowed).collect()

        for row in rows:
            with self.subTest(
                product=row["product"],
                sub_product=row["sub_product"],
            ):
                self.assertEqual(
                    row["allowed"],
                    row["expected"],
                )

    def test_received_date_boundaries(self):
        import json
        from datetime import date, timedelta

        rules = json.loads(
            (ROOT / "config" / "credit_card_rules.json")
            .read_text(encoding="utf-8")
        )

        maximum = (
            date.today()
            + timedelta(days=rules["max_future_days"])
        )

        cases = [
            ("2011-01-01", True),
            ("2010-12-31", False),
            ("2026-11-13", True),
            (maximum.isoformat(), True),
            (
                (maximum + timedelta(days=1)).isoformat(),
                False,
            ),
            ("not-a-date", False),
        ]

        df = self.spark.createDataFrame(
            cases,
            ["raw_date", "expected"],
        )

        parsed = self.processing.parse_date(
            F.col("raw_date")
        )

        maximum_expr = F.date_add(
            F.current_date(),
            rules["max_future_days"],
        )

        valid = (
            parsed.isNotNull()
            & (parsed <= maximum_expr)
            & (
                parsed >= F.lit("2011-01-01").cast("date")
            )
        )

        rows = df.withColumn("valid", valid).collect()

        for row in rows:
            with self.subTest(date=row["raw_date"]):
                self.assertEqual(
                    row["valid"],
                    row["expected"],
                )

    def test_duplicate_ranking(self):
        from pyspark.sql import Window

        cases = [
            ("100", "2026-11-10", "2026-11-11", "b"),
            ("100", "2026-11-12", "2026-11-12", "c"),
            ("100", "2026-11-12", "2026-11-13", "a"),
            ("200", "2026-11-10", "2026-11-10", "d"),
        ]

        df = self.spark.createDataFrame(
            cases,
            [
                "complaint_id_clean",
                "received",
                "sent",
                "source_record_hash",
            ],
        )

        df = (
            df.withColumn(
                "received_date",
                F.to_date("received"),
            )
            .withColumn(
                "sent_date",
                F.to_date("sent"),
            )
        )

        ordering = Window.partitionBy(
            "complaint_id_clean"
        ).orderBy(
            F.col("received_date").desc_nulls_last(),
            F.col("sent_date").desc_nulls_last(),
            F.col("source_record_hash").asc(),
        )

        ranked = df.withColumn(
            "duplicate_rank",
            F.row_number().over(ordering),
        )

        winners = ranked.filter(
            F.col("duplicate_rank") == 1
        ).collect()

        winners_by_id = {
            row["complaint_id_clean"]: row
            for row in winners
        }

        self.assertEqual(len(winners), 2)
        self.assertEqual(
            winners_by_id["100"]["sent"],
            "2026-11-13",
        )
        self.assertEqual(
            winners_by_id["200"]["duplicate_rank"],
            1,
        )

    def test_incremental_date_parser(self):
        import importlib.util

        path = ROOT / "processing" / "process_incremental.py"

        spec = importlib.util.spec_from_file_location(
            "incremental_processing",
            path,
        )

        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        cases = [
            ("2026-11-13", "2026-11-13"),
            ("11/13/2026", "2026-11-13"),
            ("2026-11-13T08:30:00", "2026-11-13"),
            ("invalid-date", None),
        ]

        df = self.spark.createDataFrame(
            cases,
            ["raw_date", "expected"],
        )

        rows = df.withColumn(
            "parsed",
            module.parse_date(F.col("raw_date")),
        ).collect()

        for row in rows:
            actual = (
                row["parsed"].isoformat()
                if row["parsed"] is not None
                else None
            )

            with self.subTest(date=row["raw_date"]):
                self.assertEqual(
                    actual,
                    row["expected"],
                )

    def test_historical_incremental_date_consistency(self):
        import importlib.util

        path = ROOT / "processing" / "process_incremental.py"

        spec = importlib.util.spec_from_file_location(
            "incremental_processing_comparison",
            path,
        )

        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        cases = [
            ("2026-11-13", "2026-11-13"),
            ("11/13/2026", "2026-11-13"),
            ("02/29/2024", "2024-02-29"),
            ("invalid-date", None),
            (None, None),
        ]

        df = self.spark.createDataFrame(
            cases,
            ["raw_date", "expected"],
        )

        df = (
            df.withColumn(
                "historical",
                self.processing.parse_date(
                    F.col("raw_date")
                ),
            )
            .withColumn(
                "incremental",
                module.parse_date(F.col("raw_date")),
            )
        )

        for row in df.collect():
            with self.subTest(date=row["raw_date"]):
                self.assertEqual(
                    row["historical"],
                    row["incremental"],
                )

                actual = (
                    row["historical"].isoformat()
                    if row["historical"] is not None
                    else None
                )

                self.assertEqual(actual, row["expected"])

if __name__ == "__main__":
    unittest.main(verbosity=2)
