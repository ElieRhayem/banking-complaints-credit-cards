import json
import tempfile
from pathlib import Path
from unittest.mock import patch

import scripts.run_incremental_pipeline as pipeline

DATE = "2026-11-13"

OLD = {
    "Credit card": "old_credit_run",
    "Credit card or prepaid card": "old_prepaid_run",
}

NEW = {
    "Credit card": "new_credit_run",
    "Credit card or prepaid card": "new_prepaid_run",
}


def fake_database():
    return {
        "database": "test",
        "complaints": 542071,
        "aggregate_sums": {},
        "aggregates_synchronized": True,
    }


def fake_manifests(target_date):
    selected = pipeline.read_selection(target_date)
    if selected is None:
        return {}

    return {
        product: {
            "path": "mock",
            "run_id": run_id,
            "records": 0,
            "uploaded": True,
        }
        for product, run_id in selected.items()
    }


def fake_extract(target_date, python, report):
    return NEW.copy()


with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    log_root = root / "logs" / "incremental_pipeline"
    log_root.mkdir(parents=True)

    quality_dir = (
        root / "data" / "incremental_processed"
        / f"ingest_date={DATE}"
    )
    quality_dir.mkdir(parents=True)

    # Deliberately invalid Spark reconciliation.
    (quality_dir / "quality_report.json").write_text(
        json.dumps({
            "requested_date": DATE,
            "reconciliation_passed": False,
            "source_run_ids": list(NEW.values()),
            "completed_at_utc": "9999-12-31T23:59:59+00:00",
        }),
        encoding="utf-8",
    )

    calls = []

    def fake_command(label, command, report, env=None):
        calls.append(label)

        if label in (
            "Preview MongoDB merge",
            "Apply MongoDB merge",
            "Refresh analytical aggregates",
        ):
            raise AssertionError(
                "MongoDB stage reached despite invalid Spark quality"
            )

        return "MOCK_COMMAND_SUCCESS"

    with (
        patch.object(pipeline, "ROOT", root),
        patch.object(pipeline, "LOG_ROOT", log_root),
        patch.object(pipeline, "inspect_database", fake_database),
        patch.object(pipeline, "inspect_manifests", fake_manifests),
        patch.object(pipeline, "extract_refresh_pair", fake_extract),
        patch.object(pipeline, "run_command", fake_command),
        patch("sys.argv", [
            "run_incremental_pipeline.py",
            "--date", DATE,
            "--refresh", "--apply",
        ]),
    ):
        pipeline.write_selection_atomic(DATE, OLD)

        try:
            pipeline.main()
        except RuntimeError as exc:
            assert "Spark quality validation failed" in str(exc), str(exc)
            print("INVALID_SPARK_REPORT_REJECTED")
        else:
            raise AssertionError("Expected quality-gate failure")

        assert pipeline.read_selection(DATE) == OLD
        print("PREVIOUS_SELECTION_RESTORED")

        assert "Preview MongoDB merge" not in calls
        assert "Apply MongoDB merge" not in calls
        assert "Refresh analytical aggregates" not in calls
        print("MONGODB_WRITE_STAGES_NOT_REACHED")

        reports = list(log_root.glob("pipeline_*.json"))
        assert len(reports) == 1

        report = json.loads(
            reports[0].read_text(encoding="utf-8")
        )

        assert report["status"] == "failed"
        assert report["selection_restored"] is True
        assert not report.get("mongo_write_started", False)

        print("FAILURE_REPORT_VALIDATED")

print("QUALITY_GATE_TEST_SUCCESS")
