"""Unit tests for Debezium snapshot, update, delete and invalid messages."""

from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
from cdc_events import parse_event  # noqa: E402


ROW = {
    "order_id": 101,
    "customer_id": 5,
    "city": "Tehran",
    "amount": "125.50",
    "status": "paid",
    "order_date": 20789,
}


def event(op: str, before=None, after=None) -> str:
    return json.dumps({"op": op, "before": before, "after": after})


class CDCEventsTests(unittest.TestCase):
    def test_snapshot_insert_and_update(self):
        for op in ("r", "c", "u"):
            parsed = parse_event(event(op, after=ROW), "lakehouse.public.orders", 0, 12)
            self.assertEqual(parsed["order_id"], 101)
            self.assertEqual(parsed["amount"], Decimal("125.50"))
            self.assertEqual(parsed["order_date"], date(1970, 1, 1).fromordinal(
                date(1970, 1, 1).toordinal() + 20789
            ))
            self.assertEqual(parsed["kafka_offset"], 12)

    def test_delete_uses_only_primary_key(self):
        parsed = parse_event(event("d", before={"order_id": 101}), "lakehouse.public.orders", 0, 18)
        self.assertEqual(parsed["op"], "d")
        self.assertEqual(parsed["order_id"], 101)
        self.assertIsNone(parsed["amount"])

    def test_tombstone(self):
        self.assertIsNone(parse_event(None, "lakehouse.public.orders", 0, 19))

    def test_rejects_malformed_and_invalid_change(self):
        invalids = [
            "{not json}",
            event("x", after=ROW),
            event("u", after={**ROW, "amount": "-1"}),
            event("c", after={**ROW, "status": "unknown"}),
            event("c", after={**ROW, "order_date": None}),
            event("c", after={**ROW, "order_id": None}),
        ]
        for value in invalids:
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_event(value, "lakehouse.public.orders", 0, 1)

    def test_decimal_not_float(self):
        parsed = parse_event(event("c", after={**ROW, "amount": "0.10"}),
                             "lakehouse.public.orders", 0, 20)
        self.assertEqual(parsed["amount"], Decimal("0.10"))

    def test_optional_payload_envelope(self):
        parsed = parse_event(json.dumps({"payload": json.loads(event("c", after=ROW))}),
                             "lakehouse.public.orders", 0, 1)
        self.assertEqual(parsed["order_id"], 101)


if __name__ == "__main__":
    unittest.main()
