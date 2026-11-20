
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingestion"))

import incremental_ingestion as collector


class TestIncrementalCountCompleteness(unittest.TestCase):

    DATE = "2026-11-18"
    PRODUCT = "Credit card"

    def run_collector(self, expected_count, actual_count):
        with tempfile.TemporaryDirectory() as temporary_dir:
            original_directory = Path.cwd()

            try:
                os.chdir(temporary_dir)

                session = Mock()
                csv_content = b"test-csv-content"

                with patch.object(
                    collector,
                    "make_session",
                    return_value=session,
                ), patch.object(
                    collector,
                    "fetch_expected_count",
                    return_value=expected_count,
                ), patch.object(
                    collector,
                    "fetch_csv",
                    return_value=(csv_content, actual_count),
                ), patch.object(
                    sys,
                    "argv",
                    [
                        "incremental_ingestion.py",
                        "--date",
                        self.DATE,
                        "--product",
                        self.PRODUCT,
                    ],
                ):
                    error = None

                    try:
                        collector.main()
                    except Exception as exc:
                        error = exc

                    base_dir = (
                        Path("data/incremental")
                        / f"ingest_date={self.DATE}"
                    )

                    run_dirs = list(base_dir.glob("run_id=*"))

                    self.assertEqual(len(run_dirs), 1)

                    run_dir = run_dirs[0]
                    csv_path = run_dir / "complaints.csv"
                    manifest_path = run_dir / "manifest.json"

                    result = {
                        "error": error,
                        "csv_exists": csv_path.exists(),
                        "manifest_exists": manifest_path.exists(),
                        "manifest": None,
                    }

                    if manifest_path.exists():
                        result["manifest"] = json.loads(
                            manifest_path.read_text(
                                encoding="utf-8"
                            )
                        )

                    session.close.assert_called_once()

                    return result

            finally:
                os.chdir(original_directory)

    def test_matching_counts_create_manifest(self):
        result = self.run_collector(60, 60)

        self.assertIsNone(result["error"])
        self.assertTrue(result["csv_exists"])
        self.assertTrue(result["manifest_exists"])

        manifest = result["manifest"]

        self.assertEqual(manifest["record_count"], 60)
        self.assertEqual(
            manifest["expected_record_count"], 60
        )
        self.assertTrue(
            manifest["count_verification_passed"]
        )
        self.assertFalse(manifest["mongodb_updated"])
        self.assertFalse(manifest["minio_uploaded"])

    def test_mismatch_rejects_export(self):
        result = self.run_collector(60, 59)

        self.assertIsInstance(
            result["error"], RuntimeError
        )

        self.assertIn(
            "CFPB export count mismatch",
            str(result["error"]),
        )

        self.assertFalse(result["csv_exists"])
        self.assertFalse(result["manifest_exists"])

    def test_zero_records_create_manifest(self):
        result = self.run_collector(0, 0)

        self.assertIsNone(result["error"])
        self.assertTrue(result["csv_exists"])
        self.assertTrue(result["manifest_exists"])

        self.assertEqual(
            result["manifest"]["record_count"], 0
        )
        self.assertEqual(
            result["manifest"]["expected_record_count"], 0
        )


if __name__ == "__main__":
    unittest.main()
