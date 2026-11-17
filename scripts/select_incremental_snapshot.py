import argparse
import json
from datetime import date
from pathlib import Path

ROOT = Path("data/incremental")

PRODUCTS = [
    "Credit card",
    "Credit card or prepaid card",
]


def get_runs(target_date):
    date_dir = ROOT / f"ingest_date={target_date}"
    runs = {product: [] for product in PRODUCTS}

    for path in sorted(date_dir.glob("run_id=*/manifest.json")):
        manifest = json.loads(path.read_text(encoding="utf-8"))

        product = manifest.get("requested_product")

        if product not in runs:
            raise RuntimeError(f"Unexpected product: {product}")

        if manifest.get("requested_date") != target_date:
            raise RuntimeError(f"Date mismatch: {path}")

        if manifest.get("status") != "extracted_and_validated":
            raise RuntimeError(f"Unvalidated run: {path}")

        runs[product].append({
            "run_id": manifest["run_id"],
            "completed_at_utc": manifest["completed_at_utc"],
        })

    return runs


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    date.fromisoformat(args.date)

    runs = get_runs(args.date)

    selected = {}

    for product in PRODUCTS:
        if not runs[product]:
            raise RuntimeError(f"No validated run for {product}")

        latest = max(
            runs[product],
            key=lambda item: item["completed_at_utc"]
        )

        selected[product] = latest["run_id"]

    selection = {
        "date": args.date,
        "selected_runs": selected
    }

    output = (
        ROOT
        / f"ingest_date={args.date}"
        / "selected_runs.json"
    )

    print(json.dumps(selection, indent=2))

    if args.apply:
        output.write_text(
            json.dumps(selection, indent=2),
            encoding="utf-8"
        )
        print("SNAPSHOT_SELECTION_SUCCESS")
    else:
        print("SNAPSHOT_SELECTION_PREVIEW_SUCCESS")


if __name__ == "__main__":
    main()
