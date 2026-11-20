
import csv
import io
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingestion"))

import incremental_ingestion as collector


class TestIncrementalCollector(unittest.TestCase):

    TARGET_DATE = "2026-11-18"
    PRODUCT = "Credit card"

    def make_csv(self, records=None):
        if records is None:
            records = []

        output = io.StringIO()
        writer = csv.DictWriter(
            output,
            fieldnames=collector.EXPECTED_COLUMNS,
            lineterminator="\n",
        )
        writer.writeheader()

        for record in records:
            row = {
                column: ""
                for column in collector.EXPECTED_COLUMNS
            }
            row.update(record)
            writer.writerow(row)

        return output.getvalue().encode("utf-8")

    def make_session(self, content, status_code=200,
                     content_type="text/csv"):
        response = Mock()
        response.status_code = status_code
        response.content = content
        response.headers = {
            "Content-Type": content_type
        }

        if status_code >= 400:
            response.raise_for_status.side_effect = (
                requests.HTTPError(
                    f"HTTP {status_code}"
                )
            )
        else:
            response.raise_for_status.return_value = None

        session = Mock()
        session.get.return_value = response
        return session

    def valid_record(self, complaint_id="123456"):
        return {
            "Date received": self.TARGET_DATE,
            "Product": self.PRODUCT,
            "Complaint ID": complaint_id,
        }

    def test_valid_response(self):
        content = self.make_csv([
            self.valid_record()
        ])
        session = self.make_session(content)

        returned, count = collector.fetch_csv(
            session,
            self.TARGET_DATE,
            self.PRODUCT,
        )

        self.assertEqual(count, 1)
        self.assertEqual(returned, content)

        session.get.assert_called_once()
        self.assertEqual(
            session.get.call_args.kwargs["params"][
                "date_received_min"
            ],
            self.TARGET_DATE,
        )

    def test_successful_empty_response(self):
        session = self.make_session(
            self.make_csv()
        )

        _, count = collector.fetch_csv(
            session,
            self.TARGET_DATE,
            self.PRODUCT,
        )

        self.assertEqual(count, 0)

    def test_http_failure(self):
        session = self.make_session(
            b"",
            status_code=503,
        )

        with self.assertRaises(requests.HTTPError):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_timeout(self):
        session = Mock()
        session.get.side_effect = requests.Timeout(
            "Simulated timeout"
        )

        with self.assertRaises(requests.Timeout):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_duplicate_complaint_id(self):
        session = self.make_session(
            self.make_csv([
                self.valid_record("123"),
                self.valid_record("123"),
            ])
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Duplicate Complaint ID",
        ):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_wrong_product(self):
        record = self.valid_record()
        record["Product"] = "Mortgage"

        session = self.make_session(
            self.make_csv([record])
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "outside requested product",
        ):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_wrong_date(self):
        record = self.valid_record()
        record["Date received"] = "2026-11-17"

        session = self.make_session(
            self.make_csv([record])
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "outside requested date",
        ):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_invalid_complaint_id(self):
        session = self.make_session(
            self.make_csv([
                self.valid_record("invalid-id")
            ])
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Invalid Complaint ID",
        ):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_invalid_content_type(self):
        session = self.make_session(
            b"<html>Error</html>",
            content_type="text/html",
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "CSV response",
        ):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_repeated_request_same_result(self):
        content = self.make_csv([
            self.valid_record("100"),
            self.valid_record("101"),
        ])

        session = self.make_session(content)

        first_content, first_count = collector.fetch_csv(
            session,
            self.TARGET_DATE,
            self.PRODUCT,
        )

        second_content, second_count = collector.fetch_csv(
            session,
            self.TARGET_DATE,
            self.PRODUCT,
        )

        self.assertEqual(first_count, second_count)
        self.assertEqual(first_content, second_content)
        self.assertEqual(session.get.call_count, 2)


    def test_empty_body_is_rejected(self):
        session = self.make_session(b"")

        with self.assertRaisesRegex(
            RuntimeError,
            "empty response body",
        ):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_invalid_utf8_is_rejected(self):
        session = self.make_session(b"\xff\xfe\xfa")

        with self.assertRaisesRegex(
            RuntimeError,
            "valid UTF-8",
        ):
            collector.fetch_csv(
                session,
                self.TARGET_DATE,
                self.PRODUCT,
            )

    def test_oversized_response_is_rejected(self):
        session = self.make_session(
            self.make_csv([
                self.valid_record()
            ])
        )

        original_limit = collector.MAX_CSV_BYTES

        try:
            collector.MAX_CSV_BYTES = 10

            with self.assertRaisesRegex(
                RuntimeError,
                "100 MiB safety limit",
            ):
                collector.fetch_csv(
                    session,
                    self.TARGET_DATE,
                    self.PRODUCT,
                )
        finally:
            collector.MAX_CSV_BYTES = original_limit

    def test_retry_configuration(self):
        session = collector.make_session()

        try:
            adapter = session.get_adapter(
                "https://www.consumerfinance.gov/"
            )

            retry = adapter.max_retries

            self.assertEqual(retry.total, 3)
            self.assertEqual(retry.connect, 3)
            self.assertEqual(retry.read, 2)

            self.assertIn(429, retry.status_forcelist)
            self.assertIn(503, retry.status_forcelist)
            self.assertIn("GET", retry.allowed_methods)

        finally:
            session.close()

    def test_safety_threshold_rejects_large_export(self):
        records = [
            self.valid_record(str(1000 + index))
            for index in range(3)
        ]

        session = self.make_session(
            self.make_csv(records)
        )

        original_limit = collector.MAX_SAFE_RECORDS

        try:
            collector.MAX_SAFE_RECORDS = 3

            with self.assertRaisesRegex(
                RuntimeError,
                "safety threshold",
            ):
                collector.fetch_csv(
                    session,
                    self.TARGET_DATE,
                    self.PRODUCT,
                )
        finally:
            collector.MAX_SAFE_RECORDS = original_limit


    def make_count_session(self, total, relation="eq",
                           status_code=200,
                           content_type="application/json"):
        response = Mock()
        response.status_code = status_code
        response.headers = {"Content-Type": content_type}
        response.json.return_value = {
            "hits": {
                "total": {
                    "value": total,
                    "relation": relation,
                }
            }
        }

        if status_code >= 400:
            response.raise_for_status.side_effect = (
                requests.HTTPError(f"HTTP {status_code}")
            )
        else:
            response.raise_for_status.return_value = None

        session = Mock()
        session.get.return_value = response
        return session

    def test_count_verification_success(self):
        session = self.make_count_session(60)

        count = collector.fetch_expected_count(
            session, self.TARGET_DATE, self.PRODUCT
        )

        self.assertEqual(count, 60)
        session.get.assert_called_once()

        params = session.get.call_args.kwargs["params"]
        self.assertEqual(params["size"], 0)
        self.assertEqual(params["product"], self.PRODUCT)

    def test_count_verification_inexact(self):
        session = self.make_count_session(
            60, relation="gte"
        )

        with self.assertRaisesRegex(
            RuntimeError, "not exact"
        ):
            collector.fetch_expected_count(
                session, self.TARGET_DATE, self.PRODUCT
            )

    def test_count_verification_invalid_value(self):
        session = self.make_count_session(-1)

        with self.assertRaisesRegex(
            RuntimeError, "Invalid CFPB complaint count"
        ):
            collector.fetch_expected_count(
                session, self.TARGET_DATE, self.PRODUCT
            )

    def test_count_verification_invalid_content_type(self):
        session = self.make_count_session(
            60, content_type="text/html"
        )

        with self.assertRaisesRegex(
            RuntimeError, "did not return JSON"
        ):
            collector.fetch_expected_count(
                session, self.TARGET_DATE, self.PRODUCT
            )

    def test_count_verification_http_failure(self):
        session = self.make_count_session(
            60, status_code=503
        )

        with self.assertRaises(requests.HTTPError):
            collector.fetch_expected_count(
                session, self.TARGET_DATE, self.PRODUCT
            )

if __name__ == "__main__":
    unittest.main()
