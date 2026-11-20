
import json
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

DATES = [
    "2026-11-18",
    "2026-11-19",
]


class TestIncrementalIdempotency(unittest.TestCase):

    def test_repeated_merge_previews(self):
        for target_date in DATES:
            with self.subTest(date=target_date):

                command = [
                    sys.executable,
                    str(
                        ROOT
                        / "database"
                        / "merge_incremental.py"
                    ),
                    "--date",
                    target_date,
                ]

                result = subprocess.run(
                    command,
                    cwd=ROOT,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=120,
                )

                self.assertEqual(
                    result.returncode,
                    0,
                    msg=result.stdout + result.stderr,
                )

                self.assertIn(
                    "INCREMENTAL_MERGE_DRY_RUN_SUCCESS",
                    result.stdout,
                )

                self.assertIn(
                    "New: 0",
                    result.stdout,
                )

                self.assertIn(
                    "Changed: 0",
                    result.stdout,
                )

                self.assertIn(
                    "MongoDB modified: No",
                    result.stdout,
                )

    def test_pipeline_lock_absent(self):
        lock_path = (
            ROOT
            / "logs"
            / "incremental_pipeline"
            / "pipeline.lock"
        )

        self.assertFalse(
            lock_path.exists(),
            "A pipeline lock exists. "
            "Check whether processing is active.",
        )

    def test_watermark_format(self):
        watermark_path = (
            ROOT
            / "logs"
            / "incremental_pipeline"
            / "watermark.json"
        )

        self.assertTrue(
            watermark_path.is_file(),
            "Watermark file is missing",
        )

        data = json.loads(
            watermark_path.read_text(encoding="utf-8")
        )

        from datetime import date

        parsed = date.fromisoformat(
            data["last_successful_date"]
        )

        self.assertLessEqual(
            parsed,
            date.today(),
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
