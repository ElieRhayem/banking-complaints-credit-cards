
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCK_PATH = (
    ROOT / "logs" / "incremental_pipeline" / "pipeline.lock"
)


def inspect_lock(path=LOCK_PATH):
    if not path.exists():
        return {
            "exists": False,
            "status": "no_lock",
        }

    stat = path.stat()
    modified = datetime.fromtimestamp(
        stat.st_mtime,
        tz=timezone.utc,
    )

    age_seconds = (
        datetime.now(timezone.utc) - modified
    ).total_seconds()

    return {
        "exists": True,
        "status": "inspection_required",
        "run_id": path.read_text(
            encoding="utf-8"
        ).strip(),
        "modified_at_utc": modified.isoformat(),
        "age_seconds": round(age_seconds, 2),
    }


def main():
    result = inspect_lock()

    print("=== PIPELINE LOCK INSPECTION ===")
    print(json.dumps(result, indent=2))

    if result["exists"]:
        print(
            "LOCK_INSPECTION_REQUIRED: "
            "Verify that no pipeline process is active "
            "before considering removal."
        )
    else:
        print("PIPELINE_LOCK_CLEAR")


if __name__ == "__main__":
    main()
