
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

RUN_ID = (
    "ede9a58571874947b68f1f81859d2a70"
)

OUTPUT = ROOT / "data" / "processed" / RUN_ID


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
    print("VALIDATION_SUCCESS")


if __name__ == "__main__":
    main()
