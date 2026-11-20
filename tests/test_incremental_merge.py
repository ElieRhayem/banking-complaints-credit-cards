
import importlib.util
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]

matches = [
    path for path in ROOT.rglob("merge_incremental.py")
    if ".venv" not in path.parts
]

if len(matches) != 1:
    raise RuntimeError(
        "Expected exactly one merge_incremental.py, "
        f"found {len(matches)}"
    )

spec = importlib.util.spec_from_file_location(
    "merge_incremental_under_test",
    matches[0],
)
merge = importlib.util.module_from_spec(spec)
spec.loader.exec_module(merge)


class TestIncrementalMerge(unittest.TestCase):

    TARGET_DATE = "2026-11-18"

    def make_document(self, complaint_id, company="Bank A"):
        return {
            "_id": str(complaint_id),
            "complaint_id": str(complaint_id),
            "product": "Credit card",
            "company": company,
            "issue": "Billing dispute",
            "received_date": datetime(
                2026, 11, 18, tzinfo=timezone.utc
            ),
        }

    def run_merge(
        self,
        incoming,
        existing=None,
        apply=False,
        write_error=None,
        inserted=0,
        modified=0,
        after_count=None,
    ):
        existing = existing or []
        existing_by_id = {
            doc["_id"]: doc for doc in existing
        }

        collection = MagicMock()
        collection.find.side_effect = lambda query: [
            dict(document)
            for document in existing
        ]

        before_count = len(existing)

        if after_count is None:
            after_count = before_count + inserted

        def count_documents(query):
            if not query:
                return before_count if not apply else after_count

            complaint_id = query.get("_id")
            if complaint_id is not None:
                return 1

            return 0

        # First unfiltered count is the before-count;
        # subsequent unfiltered counts are after-counts.
        counts = iter([before_count, after_count])

        def count_side_effect(query):
            if query == {}:
                return next(counts)
            return count_documents(query)

        collection.count_documents.side_effect = count_side_effect

        result = Mock()
        result.upserted_count = inserted
        result.modified_count = modified

        if write_error is not None:
            collection.bulk_write.side_effect = write_error
        else:
            collection.bulk_write.return_value = result

        db = MagicMock()
        db.name = "test_database"
        db.__getitem__.return_value = collection

        client = Mock()

        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)

            quality = {
                "requested_date": self.TARGET_DATE,
                "curated_count": len(incoming),
                "reconciliation_passed": True,
            }

            args = [
                "merge_incremental.py",
                "--date",
                self.TARGET_DATE,
            ]

            if apply:
                args.append("--apply")

            with (
                patch.object(
                    merge,
                    "read_batch",
                    return_value=(folder, quality, incoming),
                ),
                patch.object(
                    merge,
                    "get_database",
                    return_value=(client, db),
                ),
                patch.object(sys, "argv", args),
            ):
                error = None

                try:
                    merge.main()
                except Exception as exc:
                    error = exc

                report_path = (
                    folder / "mongodb_merge_report.json"
                )

                report_exists = report_path.exists()

            return {
                "collection": collection,
                "client": client,
                "error": error,
                "report_exists": report_exists,
            }

    def test_unchanged_business_fields(self):
        existing = self.make_document("101")
        incoming = self.make_document("101")

        self.assertFalse(
            merge.business_changed(existing, incoming)
        )

    def test_changed_business_fields(self):
        existing = self.make_document("101", "Bank A")
        incoming = self.make_document("101", "Bank B")

        self.assertTrue(
            merge.business_changed(existing, incoming)
        )

    def test_datetime_timezone_normalization(self):
        existing = self.make_document("101")
        incoming = self.make_document("101")

        existing["received_date"] = datetime(
            2026, 11, 18
        )

        self.assertFalse(
            merge.business_changed(existing, incoming)
        )

    def test_dry_run_does_not_write(self):
        incoming = [self.make_document("101")]

        outcome = self.run_merge(
            incoming=incoming,
            apply=False,
        )

        self.assertIsNone(outcome["error"])
        outcome["collection"].bulk_write.assert_not_called()
        self.assertFalse(outcome["report_exists"])
        outcome["client"].close.assert_called_once()

    def test_new_complaint_uses_upsert(self):
        incoming = [self.make_document("101")]

        outcome = self.run_merge(
            incoming=incoming,
            apply=True,
            inserted=1,
            after_count=1,
        )

        self.assertIsNone(outcome["error"])

        call = outcome["collection"].bulk_write.call_args
        operations = call.args[0]

        self.assertEqual(len(operations), 1)
        self.assertEqual(
            operations[0]._filter,
            {"_id": "101"},
        )
        self.assertTrue(operations[0]._upsert)
        self.assertIn(
            "$setOnInsert",
            operations[0]._doc,
        )
        self.assertTrue(outcome["report_exists"])

    def test_changed_complaint_uses_update(self):
        existing = self.make_document("101", "Bank A")
        incoming = self.make_document("101", "Bank B")

        outcome = self.run_merge(
            incoming=[incoming],
            existing=[existing],
            apply=True,
            modified=1,
            after_count=1,
        )

        self.assertIsNone(outcome["error"])

        operations = (
            outcome["collection"]
            .bulk_write.call_args.args[0]
        )

        self.assertEqual(len(operations), 1)
        self.assertFalse(operations[0]._upsert)
        self.assertIn("$set", operations[0]._doc)

        fields = operations[0]._doc["$set"]

        self.assertEqual(fields["company"], "Bank B")
        self.assertNotIn("source_run_id", fields)
        self.assertIn("last_updated_at", fields)

    def test_identical_replay_skips_write(self):
        existing = self.make_document("101")
        incoming = self.make_document("101")

        outcome = self.run_merge(
            incoming=[incoming],
            existing=[existing],
            apply=True,
            after_count=1,
        )

        self.assertIsNone(outcome["error"])
        outcome["collection"].bulk_write.assert_not_called()
        self.assertTrue(outcome["report_exists"])

    def test_write_failure_propagates(self):
        incoming = [self.make_document("101")]

        outcome = self.run_merge(
            incoming=incoming,
            apply=True,
            write_error=RuntimeError(
                "Simulated MongoDB write failure"
            ),
        )

        self.assertIsInstance(
            outcome["error"],
            RuntimeError,
        )
        self.assertIn(
            "Simulated MongoDB write failure",
            str(outcome["error"]),
        )
        self.assertFalse(outcome["report_exists"])
        outcome["client"].close.assert_called_once()

    def test_count_mismatch_is_detected(self):
        incoming = [self.make_document("101")]

        outcome = self.run_merge(
            incoming=incoming,
            apply=True,
            inserted=1,
            after_count=0,
        )

        self.assertIsInstance(
            outcome["error"],
            RuntimeError,
        )
        self.assertIn(
            "reconciliation failed",
            str(outcome["error"]),
        )
        self.assertFalse(outcome["report_exists"])


if __name__ == "__main__":
    unittest.main()
