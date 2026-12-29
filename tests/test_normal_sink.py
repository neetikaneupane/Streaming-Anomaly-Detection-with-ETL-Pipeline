import io
import unittest

import pyarrow.parquet as pq

from sinks import normal_sink


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.put_calls = []

    def put_object(self, Bucket, Key, Body):
        self.put_calls.append((Bucket, Key))
        self.objects[(Bucket, Key)] = bytes(Body)
        return {"ETag": "fake-etag"}


def make_records():
    return [
        {
            "event_id": "evt-2",
            "metric_name": "cpu_usage",
            "host": "web-01",
            "value": 42.5,
            "unit": "percent",
            "event_timestamp": "2026-01-01T12:10:00+00:00",
            "ingestion_timestamp": "2026-01-01T12:10:01+00:00",
            "is_spike": False,
            "is_late_arrival": False,
        },
        {
            "event_id": "evt-1",
            "metric_name": "cpu_usage",
            "host": "web-02",
            "value": 39.0,
            "unit": "percent",
            "event_timestamp": "2026-01-01T12:05:00+00:00",
            "ingestion_timestamp": "2026-01-01T12:05:01+00:00",
            "is_spike": False,
            "is_late_arrival": False,
        },
    ]


class NormalSinkTests(unittest.TestCase):
    def test_parquet_key_is_deterministic_and_order_independent(self):
        records = make_records()
        key_a = normal_sink.build_parquet_key(records)
        key_b = normal_sink.build_parquet_key(list(reversed(records)))

        self.assertEqual(key_a, key_b)
        self.assertTrue(
            key_a.startswith("year=2026/month=01/day=01/hour=12/"), key_a
        )
        self.assertTrue(key_a.endswith(".parquet"), key_a)

    def test_parquet_key_changes_when_content_changes(self):
        records = make_records()
        changed = [dict(r) for r in records]
        changed[0]["value"] = 43.0
        self.assertNotEqual(
            normal_sink.build_parquet_key(records),
            normal_sink.build_parquet_key(changed),
        )

    def test_parquet_key_is_deterministic_without_event_timestamp(self):
        records = [{"metric_name": "cpu_usage", "host": "web-01", "value": 1.0}]
        key_a = normal_sink.build_parquet_key(records)
        key_b = normal_sink.build_parquet_key(records)
        self.assertEqual(key_a, key_b)
        self.assertIn("year=unknown/", key_a)

    def test_write_parquet_overwrites_same_object_on_retry(self):
        s3 = FakeS3()
        records = make_records()

        key_a = normal_sink.write_parquet(s3, records)
        key_b = normal_sink.write_parquet(s3, records)

        self.assertEqual(key_a, key_b)
        self.assertEqual(len(s3.objects), 1)
        self.assertEqual(len(s3.put_calls), 2)

        body = next(iter(s3.objects.values()))
        table = pq.read_table(io.BytesIO(body))
        self.assertEqual(table.num_rows, 2)
        columns = set(table.column_names)
        self.assertTrue(
            {"event_id", "metric_name", "host", "value", "ingest_time"}.issubset(
                columns
            )
        )

    def test_flush_batch_is_idempotent(self):
        s3 = FakeS3()
        records = make_records()

        key_a, latency_a = normal_sink.flush_batch(s3, records)
        key_b, latency_b = normal_sink.flush_batch(s3, list(reversed(records)))

        self.assertEqual(key_a, key_b)
        self.assertEqual(len(s3.objects), 1)
        self.assertGreaterEqual(latency_a, 0.0)
        self.assertGreaterEqual(latency_b, 0.0)


if __name__ == "__main__":
    unittest.main()
