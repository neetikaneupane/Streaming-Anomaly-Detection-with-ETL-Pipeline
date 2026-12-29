import unittest
from pathlib import Path

from sinks import anomaly_sink


def make_event(**overrides):
    event = {
        "event_id": "evt-1",
        "metric_name": "cpu_usage",
        "host": "web-01",
        "value": 99.0,
        "baseline_mean": 40.0,
        "baseline_stddev": 2.0,
        "deviation_score": 29.5,
        "threshold": 46.0,
        "window_start": "2026-01-01T12:00:00+00:00",
        "window_end": "2026-01-01T12:01:00+00:00",
        "event_timestamp": "2026-01-01T12:00:30+00:00",
        "detected_at": "2026-01-01T12:00:31+00:00",
        "is_late_arrival": False,
    }
    event.update(overrides)
    return event


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._result = None
        self.rowcount = 0
        self.executed = []

    def execute(self, sql, params=None):
        norm = " ".join(sql.split())
        self.executed.append((norm, params))

        if norm.startswith("CREATE TABLE IF NOT EXISTS processed_events"):
            self.conn.schema_created = True
            self.rowcount = 0
            return
        if norm.startswith("INSERT INTO processed_events"):
            if self.conn.fail_at == "processed_events":
                raise RuntimeError("simulated DB failure")
            event_id = params[0]
            if event_id in self.conn.processed:
                self._result = None
                self.rowcount = 0
            else:
                self.conn.processed.add(event_id)
                self._result = (event_id,)
                self.rowcount = 1
            return
        if norm.startswith("INSERT INTO anomaly_events"):
            if self.conn.fail_at == "anomaly_events":
                raise RuntimeError("simulated DB failure")
            self.conn.uncommitted.append(("anomaly_events", params))
            self._result = (1,)
            self.rowcount = 1
            return
        if norm.startswith("INSERT INTO raw_metrics"):
            if self.conn.fail_at == "raw_metrics":
                raise RuntimeError("simulated DB failure")
            self.conn.uncommitted.append(("raw_metrics", params))
            self._result = (1,)
            self.rowcount = 1
            return
        raise AssertionError(f"unexpected SQL: {norm}")

    def fetchone(self):
        return self._result


class FakeConn:
    def __init__(self):
        self.processed = set()
        self.rows = []
        self.uncommitted = []
        self.commit_count = 0
        self.rollback_count = 0
        self.schema_created = False
        self.fail_at = None
        self._snapshot = (set(), [])

    def cursor(self):
        self._snapshot = (set(self.processed), list(self.uncommitted))
        return FakeCursor(self)

    def commit(self):
        self.rows.extend(self.uncommitted)
        self.uncommitted = []
        self.commit_count += 1

    def rollback(self):
        self.processed, self.uncommitted = self._snapshot
        self.rollback_count += 1


class AnomalySinkTests(unittest.TestCase):
    def test_event_id_is_explicit_or_deterministically_derived(self):
        event = make_event(event_id="abc-123")
        self.assertEqual(anomaly_sink.get_event_id(event), "abc-123")

        legacy = make_event()
        legacy.pop("event_id")
        derived_a = anomaly_sink.get_event_id(legacy)
        derived_b = anomaly_sink.get_event_id(dict(legacy))
        self.assertEqual(derived_a, derived_b)
        self.assertTrue(derived_a.startswith("fp:"))

        changed = dict(legacy, value=100.0)
        self.assertNotEqual(derived_a, anomaly_sink.get_event_id(changed))

    def test_insert_anomaly_is_idempotent(self):
        conn = FakeConn()
        cur = conn.cursor()
        event = make_event()

        self.assertTrue(anomaly_sink.insert_anomaly(cur, event))
        self.assertEqual(len(conn.uncommitted), 2)  # anomaly_events + raw_metrics
        self.assertEqual(cur.rowcount, 1)

        self.assertFalse(anomaly_sink.insert_anomaly(cur, dict(event)))
        self.assertEqual(len(conn.uncommitted), 2)
        self.assertEqual(cur.rowcount, 0)

    def test_flush_batch_skips_duplicates_and_only_inserts_new_rows(self):
        conn = FakeConn()
        event_a = make_event(event_id="evt-a")
        event_b = make_event(
            event_id="evt-b",
            event_timestamp="2026-01-01T12:01:00+00:00",
            detected_at="2026-01-01T12:01:01+00:00",
        )

        inserted, latency = anomaly_sink.flush_batch(conn, [event_a, event_b])
        self.assertEqual(inserted, 2)
        self.assertGreaterEqual(latency, 0.0)
        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(len(conn.rows), 4)

        duplicates_before = anomaly_sink.ANOMALY_SINK_DUPLICATES._value.get()
        inserted, _ = anomaly_sink.flush_batch(conn, [event_a, event_b, dict(event_a)])
        self.assertEqual(inserted, 0)
        self.assertEqual(conn.commit_count, 2)
        self.assertEqual(len(conn.rows), 4)
        self.assertEqual(
            anomaly_sink.ANOMALY_SINK_DUPLICATES._value.get(),
            duplicates_before + 3,
        )

        event_c = make_event(event_id="evt-c")
        inserted, _ = anomaly_sink.flush_batch(conn, [dict(event_a), event_c])
        self.assertEqual(inserted, 1)
        self.assertEqual(conn.commit_count, 3)
        self.assertEqual(len(conn.rows), 6)

    def test_flush_batch_rolls_back_atomically_on_error(self):
        conn = FakeConn()
        conn.fail_at = "raw_metrics"
        event = make_event()

        with self.assertRaises(RuntimeError):
            anomaly_sink.flush_batch(conn, [event])

        self.assertEqual(conn.rollback_count, 1)
        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(conn.rows, [])
        self.assertNotIn("evt-1", conn.processed)
        self.assertEqual(conn.uncommitted, [])

        # Once the transient failure clears, the retry succeeds exactly once
        conn.fail_at = None
        inserted, _ = anomaly_sink.flush_batch(conn, [event, dict(event)])
        self.assertEqual(inserted, 1)
        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(len(conn.rows), 2)

    def test_ensure_schema_creates_ledger_table(self):
        conn = FakeConn()
        anomaly_sink.ensure_schema(conn)
        self.assertTrue(conn.schema_created)
        self.assertEqual(conn.commit_count, 1)

    def test_init_sql_contains_idempotency_objects(self):
        sql = (
            Path(__file__).resolve().parent.parent
            / "infra"
            / "timescale_init.sql"
        ).read_text()
        self.assertIn("CREATE TABLE IF NOT EXISTS processed_events", sql)
        self.assertIn("event_id        TEXT                PRIMARY KEY", sql)
        self.assertIn(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_etl_metric_summaries_time_metric_host",
            sql,
        )


if __name__ == "__main__":
    unittest.main()
