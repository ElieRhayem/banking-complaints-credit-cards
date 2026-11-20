
import json
from datetime import date
from pathlib import Path

import requests

API_URL = (
    "https://www.consumerfinance.gov/"
    "data-research/consumer-complaints/search/api/v1/"
)

TARGET_DATE = "2026-11-18"
PRODUCT = "Credit card"
PAGE_SIZE = 5

OUTPUT = Path("logs/cfpb_pagination_probe.json")


def request_page(session, offset):
    params = {
        "format": "json",
        "date_received_min": TARGET_DATE,
        "date_received_max": TARGET_DATE,
        "product": PRODUCT,
        "size": PAGE_SIZE,
        "frm": offset,
    }

    response = session.get(
        API_URL,
        params=params,
        timeout=(15, 45),
    )
    response.raise_for_status()

    content_type = response.headers.get(
        "Content-Type", ""
    ).lower()

    if "json" not in content_type:
        raise RuntimeError(
            f"Expected JSON, received {content_type}"
        )

    data = response.json()

    if not isinstance(data, dict):
        raise RuntimeError(
            "Unexpected JSON response structure"
        )

    hits_section = data.get("hits")

    if not isinstance(hits_section, dict):
        raise RuntimeError(
            "Missing JSON hits section"
        )

    hits = hits_section.get("hits")

    if not isinstance(hits, list):
        raise RuntimeError(
            "Missing JSON hits list"
        )

    identifiers = []

    for hit in hits:
        if not isinstance(hit, dict):
            raise RuntimeError("Unexpected hit structure")

        identifiers.append(str(hit.get("_id")))

    return {
        "offset": offset,
        "requested_page_size": PAGE_SIZE,
        "returned_count": len(hits),
        "total_metadata": hits_section.get("total"),
        "identifiers": identifiers,
        "status_code": response.status_code,
    }


def main():
    date.fromisoformat(TARGET_DATE)

    print("=== CFPB PAGINATION PROBE ===")
    print("Date:", TARGET_DATE)
    print("Product:", PRODUCT)

    with requests.Session() as session:
        first = request_page(session, 0)
        second = request_page(session, PAGE_SIZE)

    first_ids = set(first["identifiers"])
    second_ids = set(second["identifiers"])

    result = {
        "target_date": TARGET_DATE,
        "product": PRODUCT,
        "page_size": PAGE_SIZE,
        "first_page": first,
        "second_page": second,
        "overlapping_identifiers": sorted(
            first_ids & second_ids
        ),
        "page_size_respected": (
            first["returned_count"] <= PAGE_SIZE
            and second["returned_count"] <= PAGE_SIZE
        ),
        "pages_have_distinct_records": (
            bool(first_ids)
            and bool(second_ids)
            and not bool(first_ids & second_ids)
        ),
    }

    OUTPUT.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    OUTPUT.write_text(
        json.dumps(result, indent=2, default=str),
        encoding="utf-8",
    )

    print(json.dumps(result, indent=2, default=str))

    if (
        result["page_size_respected"]
        and result["pages_have_distinct_records"]
    ):
        print("PAGINATION_PROBE_SUCCESS")
    else:
        print("PAGINATION_PROBE_NEEDS_INVESTIGATION")

    print("Report:", OUTPUT)


if __name__ == "__main__":
    try:
        main()
    except (requests.RequestException, ValueError, RuntimeError) as exc:
        print(f"PAGINATION_PROBE_FAILED: {exc}")
        raise SystemExit(1)
