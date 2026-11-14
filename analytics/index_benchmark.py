
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database


def explain_find(db, hint):
    command = {
        "find": "complaints",
        "filter": {
            "year_month": "2025-01"
        },
        "projection": {
            "_id": 1,
            "year_month": 1,
        },
        "hint": hint,
        "limit": 100,
        "batchSize": 100,
    }

    return db.command(
        "explain",
        command,
        verbosity="executionStats",
    )


def summarize(label, explanation):
    stats = explanation["executionStats"]

    summary = {
        "query": label,
        "execution_time_ms": stats.get(
            "executionTimeMillis"
        ),
        "documents_examined": stats.get(
            "totalDocsExamined"
        ),
        "keys_examined": stats.get(
            "totalKeysExamined"
        ),
        "returned": stats.get(
            "nReturned"
        ),
    }

    print(f"\n=== {label} ===")
    print(json.dumps(summary, indent=2))

    return summary


def main():
    client, db = get_database()

    try:
        indexed = explain_find(
            db, "idx_year_month"
        )

        full_scan = explain_find(
            db, {"$natural": 1}
        )

        indexed_result = summarize(
            "Indexed query", indexed
        )

        scan_result = summarize(
            "Forced collection scan", full_scan
        )

        output = {
            "filter": {
                "year_month": "2025-01"
            },
            "indexed": indexed_result,
            "collection_scan": scan_result,
        }

        output_path = (
            ROOT / "logs"
            / "mongodb_index_benchmark.json"
        )

        output_path.parent.mkdir(
            parents=True, exist_ok=True
        )

        output_path.write_text(
            json.dumps(output, indent=2),
            encoding="utf-8",
        )

        print("\nMONGODB_BENCHMARK_SUCCESS")

    finally:
        client.close()


if __name__ == "__main__":
    main()
