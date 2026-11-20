import subprocess
import sys
from unittest.mock import patch
import importlib.util
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]

SCRIPT = ROOT / "scripts" / "run_incremental_window.py"

spec = importlib.util.spec_from_file_location(
    "incremental_window",
    SCRIPT,
)

module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class TestWatermarkRecovery(unittest.TestCase):

    def test_atomic_watermark_save(self):
        with tempfile.TemporaryDirectory() as folder:
            temporary_watermark = (
                Path(folder) / "watermark.json"
            )

            with patch.object(
                module,
                "STATE_PATH",
                temporary_watermark,
            ):
                module.save_watermark(
                    date(2026, 11, 18)
                )

                first = json.loads(
                    temporary_watermark.read_text(
                        encoding="utf-8"
                    )
                )

                self.assertEqual(
                    first["last_successful_date"],
                    "2026-11-18",
                )

                module.save_watermark(
                    date(2026, 11, 19)
                )

                second = json.loads(
                    temporary_watermark.read_text(
                        encoding="utf-8"
                    )
                )

                self.assertEqual(
                    second["last_successful_date"],
                    "2026-11-19",
                )

                self.assertEqual(
                    module.load_watermark(),
                    date(2026, 11, 19),
                )

                remaining = list(
                    Path(folder).glob(".watermark.*.tmp")
                )

                self.assertEqual(
                    remaining,
                    [],
                )

    def test_failed_replacement_preserves_checkpoint(self):
        with tempfile.TemporaryDirectory() as folder:
            temporary_watermark = (
                Path(folder) / "watermark.json"
            )

            with patch.object(
                module,
                "STATE_PATH",
                temporary_watermark,
            ):
                module.save_watermark(
                    date(2026, 11, 18)
                )

                original = (
                    temporary_watermark.read_bytes()
                )

                with patch.object(
                    module.os,
                    "replace",
                    side_effect=OSError(
                        "Simulated replacement failure"
                    ),
                ):
                    with self.assertRaises(OSError):
                        module.save_watermark(
                            date(2026, 11, 19)
                        )

                self.assertEqual(
                    temporary_watermark.read_bytes(),
                    original,
                )

                self.assertEqual(
                    module.load_watermark(),
                    date(2026, 11, 18),
                )

                self.assertEqual(
                    list(
                        Path(folder).glob(
                            ".watermark.*.tmp"
                        )
                    ),
                    [],
                )


    def test_failed_pipeline_does_not_advance_watermark(self):
        import io
        from contextlib import redirect_stdout

        with tempfile.TemporaryDirectory() as folder:
            temporary_watermark = (
                Path(folder) / "watermark.json"
            )

            with patch.object(
                module,
                "STATE_PATH",
                temporary_watermark,
            ):
                module.save_watermark(
                    date(2026, 11, 18)
                )

                with patch.object(
                    sys,
                    "argv",
                    [
                        "run_incremental_window.py",
                        "--through",
                        "2026-11-19",
                        "--lookback-days",
                        "0",
                        "--apply",
                    ],
                ):
                    with patch.object(
                        module.subprocess,
                        "run",
                        side_effect=subprocess.CalledProcessError(
                            1,
                            ["simulated-pipeline"],
                        ),
                    ):
                        with redirect_stdout(io.StringIO()):
                            with self.assertRaises(
                                subprocess.CalledProcessError
                            ):
                                module.main()

                self.assertEqual(
                    module.load_watermark(),
                    date(2026, 11, 18),
                )

if __name__ == "__main__":
    unittest.main(verbosity=2)
