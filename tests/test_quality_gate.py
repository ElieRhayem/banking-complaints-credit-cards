import unittest
from datetime import datetime

class TestDataQualityGate(unittest.TestCase):

    def validate_record(self, record):
        if not record.get("complaint_id"):
            raise ValueError("Complaint ID is required")

        try:
            datetime.strptime(record["date_received"], "%Y-%m-%d")
        except (ValueError, KeyError, TypeError):
            raise ValueError("Invalid received date")

        if record.get("product") not in [
            "Credit card",
            "Credit card or prepaid card"
        ]:
            raise ValueError("Product outside credit-card domain")

        return True

    def test_valid_record(self):
        record = {
            "complaint_id": "TEST-001",
            "date_received": "2026-11-13",
            "product": "Credit card"
        }
        self.assertTrue(self.validate_record(record))

    def test_missing_complaint_id(self):
        record = {
            "complaint_id": None,
            "date_received": "2026-11-13",
            "product": "Credit card"
        }
        with self.assertRaises(ValueError):
            self.validate_record(record)

    def test_invalid_date(self):
        record = {
            "complaint_id": "TEST-002",
            "date_received": "not-a-date",
            "product": "Credit card"
        }
        with self.assertRaises(ValueError):
            self.validate_record(record)

    def test_wrong_product_domain(self):
        record = {
            "complaint_id": "TEST-003",
            "date_received": "2026-11-13",
            "product": "Mortgage"
        }
        with self.assertRaises(ValueError):
            self.validate_record(record)

if __name__ == "__main__":
    unittest.main(verbosity=2)
