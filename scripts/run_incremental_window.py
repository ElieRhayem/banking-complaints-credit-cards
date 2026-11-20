import os
import uuid
import argparse
import json
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATE_PATH = ROOT / "logs" / "incremental_pipeline" / "watermark.json"

def load_watermark():
    if not STATE_PATH.exists():
        return None
    state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    return date.fromisoformat(state["last_successful_date"])


def save_watermark(day):
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)

    payload = {
        "last_successful_date": day.isoformat(),
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    temporary = STATE_PATH.parent / (
        f".watermark.{uuid.uuid4().hex}.tmp"
    )

    try:
        temporary.write_text(
            json.dumps(payload, indent=2),
            encoding="utf-8",
        )

        os.replace(temporary, STATE_PATH)

    finally:
        temporary.unlink(missing_ok=True)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--through", required=True)
    parser.add_argument("--initial-date", default="2026-11-13")
    parser.add_argument("--lookback-days", type=int, default=2)
    parser.add_argument("--max-days", type=int, default=7)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    through = date.fromisoformat(args.through)
    initial = date.fromisoformat(args.initial_date)
    today = datetime.now(timezone.utc).date()

    if args.lookback_days < 0 or args.max_days < 1:
        raise ValueError("Invalid lookback or maximum day count")
    if through > today:
        raise ValueError("Cannot process future dates")

    watermark = load_watermark()
    if watermark and watermark > through:
        raise ValueError("Target date precedes saved watermark")

    if watermark:
        start = max(initial, watermark - timedelta(days=args.lookback_days))
    else:
        start = initial

    if start > through:
        raise ValueError("Start date is after target date")

    days = [
        start + timedelta(days=i)
        for i in range((through - start).days + 1)
    ]

    if len(days) > args.max_days:
        raise ValueError(
            f"Requested {len(days)} dates, exceeding --max-days={args.max_days}"
        )

    print("=== INCREMENTAL WINDOW CONTROLLER ===")
    print("Previous watermark:", watermark or "Not initialized")
    print("Processing dates:", ", ".join(map(str, days)))
    print("Mode:", "APPLY" if args.apply else "PREVIEW")

    if not args.apply:
        print("No ingestion or database changes performed.")
        print("WINDOW_PREVIEW_SUCCESS")
        return

    for day in days:
        print(f"\n=== Processing {day} ===", flush=True)
        command = [
            sys.executable,
            str(ROOT / "scripts" / "run_incremental_pipeline.py"),
            "--date", day.isoformat(),
            "--apply"
        ]

        # Re-extract previously processed dates to capture
        # complaints published after their original ingestion.
        if watermark is not None and day <= watermark:
            command.append("--refresh")

        subprocess.run(command, cwd=ROOT, check=True)

        # Only advance the checkpoint for a newly completed date.
        if watermark is None or day > watermark:
            save_watermark(day)
            watermark = day

    print("\nINCREMENTAL_WINDOW_SUCCESS")
    print("Final watermark:", watermark)

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"INCREMENTAL_WINDOW_FAILED: {exc}")
        sys.exit(1)
