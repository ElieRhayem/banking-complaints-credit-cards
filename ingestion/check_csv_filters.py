import csv
import io
from datetime import datetime
import requests

URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"

params = {
    "format": "csv",
    "date_received_min": "2026-11-13",
    "date_received_max": "2026-11-13",
    "product": "Credit card",
}

response = requests.get(URL, params=params, timeout=60)
response.raise_for_status()

content_type = response.headers.get("Content-Type", "")
if "csv" not in content_type.lower():
    raise RuntimeError(f"Unexpected content type: {content_type}")

records = list(csv.DictReader(io.StringIO(response.text)))

dates = set()
products = set()
invalid_dates = []

for record in records:
    raw_date = record["Date received"]
    parsed_date = datetime.fromisoformat(
        raw_date.replace("Z", "+00:00")
    ).date()

    dates.add(str(parsed_date))
    products.add(record["Product"])

    if str(parsed_date) != "2026-11-13":
        invalid_dates.append(raw_date)

print("HTTP status:", response.status_code)
print("Records returned:", len(records))
print("Dates found:", sorted(dates))
print("Products found:", sorted(products))
print("Records outside requested date:", len(invalid_dates))

if (
    len(records) > 0
    and not invalid_dates
    and products == {"Credit card"}
):
    print("CSV_DATE_FILTER_CHECK_SUCCESS")
else:
    print("CSV_DATE_FILTER_CHECK_REQUIRES_REVIEW")
