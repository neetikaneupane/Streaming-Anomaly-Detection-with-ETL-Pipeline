import unittest
import uuid
from datetime import datetime, timezone, timedelta
from unittest.mock import patch

from producer import producer


class ProducerTests(unittest.TestCase):
    def test_build_event_includes_unique_event_ids(self):
        now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        event_a = producer.build_event("cpu_usage", "web-01", now)
        event_b = producer.build_event("cpu_usage", "web-01", now)

        self.assertIn("event_id", event_a)
        uuid.UUID(event_a["event_id"])
        self.assertNotEqual(event_a["event_id"], event_b["event_id"])

    def test_build_event_has_expected_shape(self):
        now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        with patch.object(producer.random, "random", return_value=1.0):
            event = producer.build_event("api_latency", "api-01", now)

        for key in (
            "event_id",
            "metric_name",
            "host",
            "value",
            "unit",
            "event_timestamp",
            "ingestion_timestamp",
            "is_spike",
            "is_late_arrival",
        ):
            self.assertIn(key, event)
        self.assertEqual(event["metric_name"], "api_latency")
        self.assertEqual(event["host"], "api-01")
        self.assertEqual(event["unit"], "ms")
        self.assertEqual(event["ingestion_timestamp"], now.isoformat())
        self.assertFalse(event["is_spike"])
        self.assertFalse(event["is_late_arrival"])

    def test_seasonal_value_stays_within_metric_bounds(self):
        for metric_name, cfg in producer.METRICS.items():
            for hour in range(24):
                now = datetime(2026, 1, 1, hour, 30, tzinfo=timezone.utc)
                value = producer.seasonal_value(metric_name, now)
                self.assertGreaterEqual(value, cfg["min"], f"{metric_name} @ {hour}")
                self.assertLessEqual(value, cfg["max"], f"{metric_name} @ {hour}")

    def test_spike_injection_respects_probability(self):
        with patch.object(producer.random, "random", return_value=0.0):
            value, is_spike = producer.maybe_inject_spike("cpu_usage", 10.0)
        self.assertTrue(is_spike)
        self.assertEqual(value, 30.0)

        with patch.object(producer.random, "random", return_value=1.0):
            value, is_spike = producer.maybe_inject_spike("cpu_usage", 10.0)
        self.assertFalse(is_spike)
        self.assertEqual(value, 10.0)

    def test_late_arrival_timestamp(self):
        now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        with patch.object(producer.random, "random", return_value=0.0):
            ts, is_late = producer.get_event_timestamp(now)
        self.assertTrue(is_late)
        parsed = datetime.fromisoformat(ts)
        self.assertEqual(now - parsed, timedelta(seconds=30))

        with patch.object(producer.random, "random", return_value=1.0):
            ts, is_late = producer.get_event_timestamp(now)
        self.assertFalse(is_late)
        self.assertEqual(ts, now.isoformat())


if __name__ == "__main__":
    unittest.main()
