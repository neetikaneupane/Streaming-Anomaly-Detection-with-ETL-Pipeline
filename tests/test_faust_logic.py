import copy
import unittest
from datetime import datetime, timezone

from faust_app import app as faust_app


class FakeTable(dict):
    def __getitem__(self, key):
        if key not in self:
            self[key] = {}
        return super().__getitem__(key)


class FakeTopic:
    def __init__(self):
        self.sent = []

    async def send(self, **kwargs):
        self.sent.append(kwargs)


class FakeStream:
    def __init__(self, events):
        self._iter = iter(events)

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return next(self._iter)
        except StopIteration:
            raise StopAsyncIteration


def make_event(event_id, metric_name, host, value, ts):
    return {
        "event_id": event_id,
        "metric_name": metric_name,
        "host": host,
        "value": value,
        "event_timestamp": ts.isoformat(),
    }


class FaustHelperTests(unittest.TestCase):
    def test_window_bounds(self):
        self.assertEqual(
            faust_app.get_window_start("2026-01-01T12:34:56.789Z"),
            "2026-01-01T12:34:00+00:00",
        )
        self.assertEqual(
            faust_app.get_window_end("2026-01-01T12:34:00+00:00"),
            "2026-01-01T12:35:00+00:00",
        )

    def test_is_late_uses_grace_period(self):
        now = datetime(2026, 1, 1, 12, 5, tzinfo=timezone.utc)
        within_grace = {"event_timestamp": "2026-01-01T12:04:40+00:00"}
        outside_grace = {"event_timestamp": "2026-01-01T12:04:20+00:00"}
        self.assertFalse(faust_app.is_late(within_grace, now))
        self.assertTrue(faust_app.is_late(outside_grace, now))

    def test_update_state_and_weighted_baseline(self):
        state = {}
        state = faust_app.update_state(state, 10.0, "2026-01-01T12:00:00+00:00")
        self.assertIsNone(faust_app.get_baseline(state))

        state = faust_app.update_state(state, 20.0, "2026-01-01T12:01:00+00:00")
        self.assertIsNone(faust_app.get_baseline(state))
        self.assertEqual(len(state["window_history"]), 1)
        self.assertEqual(state["window_history"][0]["mean"], 10.0)

        state = faust_app.update_state(state, 30.0, "2026-01-01T12:02:00+00:00")
        baseline = faust_app.get_baseline(state)
        self.assertIsNotNone(baseline)
        # window means are 10 and 20, weighted 1:2 => 16.6667
        self.assertEqual(baseline["mean"], 16.6667)
        self.assertEqual(baseline["windows_used"], 2)

    def test_window_history_is_capped(self):
        state = {}
        for minute in range(15):
            state = faust_app.update_state(
                state,
                float(minute),
                f"2026-01-01T12:{minute:02d}:00+00:00",
            )
        self.assertLessEqual(
            len(state["window_history"]), faust_app.STATE_WINDOW_COUNT
        )

    def test_event_identity_prefers_event_id_and_is_deterministic(self):
        event = {
            "event_id": "evt-1",
            "metric_name": "cpu_usage",
            "host": "web-01",
            "value": 42.0,
            "event_timestamp": "2026-01-01T12:00:00+00:00",
        }
        self.assertEqual(faust_app.get_event_id(event), "evt-1")

        legacy = {k: v for k, v in event.items() if k != "event_id"}
        id_a = faust_app.get_event_id(legacy)
        id_b = faust_app.get_event_id(dict(legacy))
        self.assertEqual(id_a, id_b)
        self.assertTrue(id_a.startswith("fp:"))

        changed = dict(legacy, value=43.0)
        self.assertNotEqual(id_a, faust_app.get_event_id(changed))

    def test_remember_event_id_is_bounded_and_deduped(self):
        state = {}
        self.assertFalse(faust_app.is_duplicate_event(state, "evt-1"))
        faust_app.remember_event_id(state, "evt-1")
        self.assertTrue(faust_app.is_duplicate_event(state, "evt-1"))
        faust_app.remember_event_id(state, "evt-1")
        self.assertEqual(state["seen_event_ids"], ["evt-1"])

        state = {}
        for i in range(faust_app.SEEN_EVENT_IDS_LIMIT + 5):
            faust_app.remember_event_id(state, f"evt-{i}")
        self.assertEqual(
            len(state["seen_event_ids"]), faust_app.SEEN_EVENT_IDS_LIMIT
        )
        self.assertNotIn("evt-0", state["seen_event_ids"])
        self.assertIn(
            f"evt-{faust_app.SEEN_EVENT_IDS_LIMIT + 4}",
            state["seen_event_ids"],
        )


class FaustProcessingTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def tearDownClass(cls):
        loop = getattr(faust_app.app, "_loop", None)
        if loop is not None and not loop.is_closed():
            loop.close()

    async def asyncSetUp(self):
        self._saved = (
            faust_app.metric_states,
            faust_app.normal_topic,
            faust_app.anomalies_topic,
            faust_app.dead_letter_topic,
            faust_app._seen_state_keys,
        )
        self.table = FakeTable()
        self.normal = FakeTopic()
        self.anomalies = FakeTopic()
        self.dead_letter = FakeTopic()
        faust_app.metric_states = self.table
        faust_app.normal_topic = self.normal
        faust_app.anomalies_topic = self.anomalies
        faust_app.dead_letter_topic = self.dead_letter
        faust_app._seen_state_keys = set()

    async def asyncTearDown(self):
        (
            faust_app.metric_states,
            faust_app.normal_topic,
            faust_app.anomalies_topic,
            faust_app.dead_letter_topic,
            faust_app._seen_state_keys,
        ) = self._saved

    async def test_duplicate_event_is_skipped_idempotently(self):
        base = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        events = [
            make_event("evt-1", "cpu_usage", "web-01", 10.0, base),
            make_event(
                "evt-2", "cpu_usage", "web-01", 10.0, base.replace(minute=1)
            ),
            make_event(
                "evt-3", "cpu_usage", "web-01", 10.0, base.replace(minute=2)
            ),
        ]
        await faust_app.process_metrics.fun(FakeStream(events))

        key = "cpu_usage:web-01"
        state_before = copy.deepcopy(self.table[key])
        normal_before = len(self.normal.sent)
        anomalies_before = len(self.anomalies.sent)
        skipped_before = (
            faust_app.FAUST_DUPLICATES_SKIPPED.labels(
                metric_name="cpu_usage", host="web-01"
            )._value.get()
        )

        # Kafka redelivery of the first event must be a no-op
        await faust_app.process_metrics.fun(FakeStream([dict(events[0])]))

        self.assertEqual(self.table[key], state_before)
        self.assertEqual(len(self.normal.sent), normal_before)
        self.assertEqual(len(self.anomalies.sent), anomalies_before)
        skipped_after = (
            faust_app.FAUST_DUPLICATES_SKIPPED.labels(
                metric_name="cpu_usage", host="web-01"
            )._value.get()
        )
        self.assertEqual(skipped_after, skipped_before + 1)

        # A genuinely new event is still processed
        new_event = make_event(
            "evt-4", "cpu_usage", "web-01", 100.0, base.replace(minute=3)
        )
        await faust_app.process_metrics.fun(FakeStream([new_event]))
        self.assertEqual(len(self.anomalies.sent), 1)
        self.assertEqual(self.anomalies.sent[0]["value"]["deviation_score"] > 3, True)
        self.assertEqual(self.anomalies.sent[0]["value"]["event_id"], "evt-4")

    async def test_failed_event_is_dead_lettered(self):
        bad_event = {"event_id": "bad-1", "host": "web-01"}
        await faust_app.process_metrics.fun(FakeStream([bad_event]))

        self.assertEqual(len(self.dead_letter.sent), 1)
        record = self.dead_letter.sent[0]["value"]
        self.assertEqual(record["error_type"], "KeyError")
        self.assertEqual(record["metric_name"], "unknown")
        self.assertEqual(record["original_event"], bad_event)
        self.assertFalse(self.table)


if __name__ == "__main__":
    unittest.main()
