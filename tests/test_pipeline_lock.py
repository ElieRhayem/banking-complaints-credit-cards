
import importlib.util
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "inspect_pipeline_lock.py"

spec = importlib.util.spec_from_file_location(
    "pipeline_lock_inspector",
    SCRIPT,
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class TestPipelineLock(unittest.TestCase):

    def test_missing_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "pipeline.lock"

            result = module.inspect_lock(path)

            self.assertFalse(result["exists"])
            self.assertEqual(
                result["status"],
                "no_lock",
            )

    def test_existing_lock_requires_inspection(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "pipeline.lock"
            path.write_text(
                "test-run-123",
                encoding="utf-8",
            )

            result = module.inspect_lock(path)

            self.assertTrue(result["exists"])
            self.assertEqual(
                result["status"],
                "inspection_required",
            )
            self.assertEqual(
                result["run_id"],
                "test-run-123",
            )
            self.assertGreaterEqual(
                result["age_seconds"],
                0,
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
