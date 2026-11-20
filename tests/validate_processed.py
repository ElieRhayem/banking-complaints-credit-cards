import re
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

RUN_ID = (
    "ede9a58571874947b68f1f81859d2a70"
)

OUTPUT = ROOT / "data" / "processed" / RUN_ID


def validate_incremental_reports():
    incremental_root = (
        ROOT / "data" / "incremental_processed"
    )

    if not incremental_root.is_dir():
        print(
            "Incremental output directory not found; "
            "no incremental reports to validate."
        )
        return

    reports = sorted(
        incremental_root.glob(
            "ingest_date=*/quality_report.json"
        )
    )

    if not reports:
        print(
            "No incremental quality reports found."
        )
        return

    print("\n=== INCREMENTAL QUALITY VALIDATION ===")

    for report_path in reports:
        report = json.loads(
            report_path.read_text(encoding="utf-8")
        )

        source = report["source_count"]
        non_domain = report["non_domain_count"]
        candidates = report["domain_candidate_count"]
        rejected = report["rejected_count"]
        duplicates = report["duplicate_count"]
        curated = report["curated_count"]
        suspicious = report["suspicious_count"]

        if report.get("ingestion_type") != "incremental":
            raise RuntimeError(
                f"Invalid ingestion type: {report_path}"
            )

        if not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}",
            str(report.get("requested_date", ""))
        ):
            raise RuntimeError(
                f"Invalid requested date: {report_path}"
            )

        if source != non_domain + candidates:
            raise RuntimeError(
                f"Source reconciliation failed: {report_path}"
            )

        if candidates != (
            rejected + duplicates + curated
        ):
            raise RuntimeError(
                f"Domain reconciliation failed: {report_path}"
            )

        if not all(
            isinstance(value, int) and value >= 0
            for value in [
                source, non_domain, candidates,
                rejected, duplicates,
                curated, suspicious
            ]
        ):
            raise RuntimeError(
                f"Invalid count values: {report_path}"
            )

        if suspicious > curated:
            raise RuntimeError(
                f"Suspicious count exceeds curated count: "
                f"{report_path}"
            )

        if report.get("reconciliation_passed") is not True:
            raise RuntimeError(
                f"Reconciliation flag is false: {report_path}"
            )

        output_dir = report_path.parent

        for folder in [
            "curated",
            "rejected",
            "duplicates",
            "suspicious",
        ]:
            if not (output_dir / folder).is_dir():
                raise RuntimeError(
                    f"Missing incremental folder: "
                    f"{output_dir / folder}"
                )

        print(
            f"{report['requested_date']}: "
            f"source={source:,}, "
            f"curated={curated:,}, "
            f"rejected={rejected:,}, "
            f"duplicates={duplicates:,} - PASS"
        )

    print(
        f"Incremental quality reports validated: "
        f"{len(reports)}"
    )

def main():
    report_path = OUTPUT / "quality_report.json"

    assert report_path.is_file(), (
        "Missing quality report"
    )

    report = json.loads(
        report_path.read_text(encoding="utf-8")
    )

    source = report["source_count"]
    non_domain = report["non_domain_count"]
    candidates = report["domain_candidate_count"]
    rejected = report["rejected_count"]
    duplicates = report["duplicate_count"]
    curated = report["curated_count"]

    assert source == 18_699_649
    assert source == non_domain + candidates
    assert candidates == (
        rejected + duplicates + curated
    )
    assert curated > 0
    assert report["reconciliation_passed"] is True

    required = [
        "curated",
        "rejected",
        "duplicates",
        "suspicious",
        "aggregates/monthly",
        "aggregates/issues",
        "aggregates/companies",
        "aggregates/states",
        "aggregates/channels",
        "aggregates/responses",
    ]

    for folder in required:
        path = OUTPUT / folder

        assert path.is_dir(), (
            f"Missing output directory: {folder}"
        )

        parquet_files = list(
            path.glob("*.parquet")
        )

        # Empty rejected/duplicate outputs can still
        # produce an empty Parquet directory depending
        # on Spark's write behavior.
        if folder not in (
            "rejected", "duplicates", "suspicious"
        ):
            assert parquet_files, (
                f"No Parquet files in {folder}"
            )

    print("Source:", source)
    print("Candidates:", candidates)
    print("Rejected:", rejected)
    print("Duplicates:", duplicates)
    print("Curated:", curated)
    print("Suspicious:", report["suspicious_count"])
    validate_incremental_reports()
    print("\nPROCESSED_DATA_VALIDATION_SUCCESS")


if __name__ == "__main__":
    main()
