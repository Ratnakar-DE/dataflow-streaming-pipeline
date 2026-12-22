import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from event_validation import parse_event


def raw(payload) -> bytes:
    return json.dumps(payload).encode("utf-8")


GOOD = {
    "event_id": "evt-1",
    "event_type": "purchase",
    "event_time": "2026-01-01T12:00:00Z",
    "customer_id": "cust-9",
    "amount": 42.5,
}


class TestParseEvent(unittest.TestCase):
    def test_good_event(self):
        event, dead = parse_event(raw(GOOD))
        self.assertIsNone(dead)
        self.assertEqual(event["event_id"], "evt-1")
        self.assertEqual(event["amount"], 42.5)

    def test_missing_field_goes_to_dead_letter(self):
        payload = dict(GOOD)
        del payload["event_id"]
        event, dead = parse_event(raw(payload))
        self.assertIsNone(event)
        self.assertIn("missing_fields: event_id", dead["failure_reason"])

    def test_unparseable_json(self):
        event, dead = parse_event(b"not json {")
        self.assertIsNone(event)
        self.assertTrue(dead["failure_reason"].startswith("unparseable_json"))

    def test_bad_timestamp(self):
        payload = dict(GOOD, event_time="yesterday-ish")
        event, dead = parse_event(raw(payload))
        self.assertIsNone(event)
        self.assertEqual(dead["failure_reason"], "invalid_event_time")

    def test_non_numeric_amount(self):
        payload = dict(GOOD, amount="lots")
        event, dead = parse_event(raw(payload))
        self.assertIsNone(event)
        self.assertEqual(dead["failure_reason"], "amount_not_numeric")


if __name__ == "__main__":
    unittest.main()
