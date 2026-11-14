import csv
import io
import requests

URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"

BASE_PARAMS = {
    "format": "csv",
    "date_received_min": "2026-11-13",
    "date_received_max": "2026-11-14",
    "product": "Credit card",
    "size": 2,
    "no_aggs": "true",
}

def fetch_page(offset):
    params = {**BASE_PARAMS, "frm": offset}
    response = requests.get(URL, params=params, timeout=60)
    response.raise_for_status()

    content_type = response.headers.get("Content-Type", "")
    if "csv" not in content_type.lower():
        raise RuntimeError(f"Unexpected content type: {content_type}")

    reader = csv.DictReader(io.StringIO(response.text))
    records = list(reader)

    print(f"\nOffset: {offset}")
    print(f"HTTP status: {response.status_code}")
    print(f"Records returned: {len(records)}")
    print(f"Columns: {len(reader.fieldnames or [])}")
    print("Complaint IDs:", [r.get("Complaint ID") for r in records])

    return records

def main():
    first = fetch_page(0)
    second = fetch_page(2)

    ids_first = {r.get("Complaint ID") for r in first}
    ids_second = {r.get("Complaint ID") for r in second}

    overlap = ids_first & ids_second

    print("\n=== PAGINATION CHECK ===")
    print("First page records:", len(first))
    print("Second page records:", len(second))
    print("Overlapping complaint IDs:", sorted(overlap))

    if len(first) == 2 and len(second) == 2 and not overlap:
        print("CSV_PAGINATION_CHECK_SUCCESS")
    else:
        print("CSV_PAGINATION_CHECK_REQUIRES_REVIEW")

if __name__ == "__main__":
    main()
