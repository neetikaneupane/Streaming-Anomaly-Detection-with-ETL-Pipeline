import importlib.util
import io
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


class _FakeDAG:
    def __init__(self, *args, **kwargs):
        self.dag_id = kwargs.get("dag_id")

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False


class _FakePythonOperator:
    def __init__(self, task_id=None, python_callable=None, **kwargs):
        self.task_id = task_id
        self.python_callable = python_callable

    def __rshift__(self, other):
        return other


def load_etl_module():
    airflow = types.ModuleType("airflow")
    airflow.DAG = _FakeDAG
    operators = types.ModuleType("airflow.operators")
    python_mod = types.ModuleType("airflow.operators.python")
    python_mod.PythonOperator = _FakePythonOperator

    saved = {
        name: sys.modules.get(name)
        for name in ("airflow", "airflow.operators", "airflow.operators.python")
    }
    sys.modules["airflow"] = airflow
    sys.modules["airflow.operators"] = operators
    sys.modules["airflow.operators.python"] = python_mod
    try:
        path = (
            Path(__file__).resolve().parent.parent
            / "airflow"
            / "dags"
            / "dag_etl_pipeline.py"
        )
        spec = importlib.util.spec_from_file_location("dag_etl_pipeline_under_test", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        for name, value in saved.items():
            if value is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = value
    return module


class FakeTI:
    def __init__(self, store):
        self.store = store

    def xcom_push(self, key, value):
        self.store[key] = value

    def xcom_pull(self, key=None, task_ids=None):
        return self.store.get(key)


def ti_context(store):
    return {"ti": FakeTI(store)}


class FakeSummaryCursor:
    def __init__(self, keys=None):
        self.keys = keys if keys is not None else set()
        self.executed = []
        self.rowcount = 0

    def execute(self, sql, params=None):
        norm = " ".join(sql.split())
        self.executed.append((norm, params))
        if "INSERT INTO etl_metric_summaries" not in norm:
            raise AssertionError(f"unexpected SQL: {norm}")
        if "WHERE NOT EXISTS" not in norm or "ON CONFLICT DO NOTHING" not in norm:
            raise AssertionError(f"expected idempotency guard in SQL: {norm}")
        key = (params[0], params[1], params[2])
        if key in self.keys:
            self.rowcount = 0
        else:
            self.keys.add(key)
            self.rowcount = 1


class FakeDBConn:
    def __init__(self):
        self.keys = set()
        self.cursor_obj = FakeSummaryCursor(self.keys)
        self.commit_count = 0
        self.close_count = 0

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.commit_count += 1

    def close(self):
        self.close_count += 1


class FakeS3:
    def __init__(self, objects=None):
        self.objects = dict(objects or {})

    def list_objects_v2(self, Bucket):
        contents = [
            {"Key": key}
            for (bucket, key) in sorted(self.objects)
            if bucket == Bucket
        ]
        return {"Contents": contents} if contents else {}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def copy_object(self, Bucket, CopySource, Key):
        source = (CopySource["Bucket"], CopySource["Key"])
        self.objects[(Bucket, Key)] = self.objects[source]

    def delete_object(self, Bucket, Key):
        self.objects.pop((Bucket, Key), None)


class EtlPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.etl = load_etl_module()

    def _raw_store(self):
        records = [
            {
                "metric_name": "cpu_usage",
                "host": "web-01",
                "value": 10.0,
                "unit": "percent",
                "event_timestamp": "2026-01-01T12:01:00+00:00",
            },
            {
                "metric_name": "cpu_usage",
                "host": "web-01",
                "value": 20.0,
                "unit": "percent",
                "event_timestamp": "2026-01-01T12:10:00+00:00",
            },
            {
                "metric_name": "api_latency",
                "host": "api-01",
                "value": 100.0,
                "unit": "ms",
                "event_timestamp": "2026-01-01T12:20:00+00:00",
            },
            {
                "metric_name": "cpu_usage",
                "host": "web-01",
                "value": -5.0,
                "unit": "percent",
                "event_timestamp": "2026-01-01T12:24:00+00:00",
            },
            {
                "metric_name": None,
                "host": "web-02",
                "value": 50.0,
                "unit": "percent",
                "event_timestamp": "2026-01-01T12:25:00+00:00",
            },
        ]
        store = {"raw_records": pd.DataFrame(records).to_json()}
        self.etl.transform(**ti_context(store))
        return store

    def test_transform_cleans_and_aggregates(self):
        store = self._raw_store()
        summary = pd.read_json(io.StringIO(store["summary"]))

        self.assertEqual(len(summary), 2)
        cpu = summary[
            (summary["metric_name"] == "cpu_usage") & (summary["host"] == "web-01")
        ].iloc[0]
        self.assertEqual(cpu["event_count"], 2)
        self.assertAlmostEqual(cpu["avg_value"], 15.0)
        self.assertAlmostEqual(cpu["min_value"], 10.0)
        self.assertAlmostEqual(cpu["max_value"], 20.0)
        self.assertAlmostEqual(cpu["stddev_value"], 7.0710678, places=4)
        self.assertEqual(cpu["anomaly_count"], 0)

        latency = summary[summary["metric_name"] == "api_latency"].iloc[0]
        self.assertEqual(latency["event_count"], 1)
        self.assertEqual(latency["stddev_value"], 0.0)
        self.assertIn("processed_at", summary.columns)

    def test_load_summary_rows_is_idempotent(self):
        store = self._raw_store()
        summary = pd.read_json(io.StringIO(store["summary"]))
        summary["window"] = pd.to_datetime(summary["window"], utc=True)
        summary["processed_at"] = "2026-01-01T12:30:00+00:00"

        cur = FakeSummaryCursor()
        self.assertEqual(self.etl.load_summary_rows(cur, summary), 2)
        self.assertEqual(self.etl.load_summary_rows(cur, summary), 0)
        self.assertEqual(len(cur.executed), 4)

    def test_load_to_timescale_is_idempotent_across_runs(self):
        store = self._raw_store()
        conn = FakeDBConn()
        with mock.patch.object(
            self.etl.psycopg2, "connect", return_value=conn
        ) as connect:
            self.etl.load_to_timescale(**ti_context(store))
            self.etl.load_to_timescale(**ti_context(store))

        self.assertEqual(connect.call_count, 2)
        self.assertEqual(conn.cursor_obj.rowcount, 0)  # last run inserted nothing
        self.assertEqual(conn.commit_count, 2)
        self.assertEqual(conn.close_count, 2)
        self.assertEqual(len(conn.keys), 2)

    def test_extract_reads_parquet_files(self):
        df = pd.DataFrame(
            [
                {
                    "metric_name": "cpu_usage",
                    "host": "web-01",
                    "value": 10.0,
                    "unit": "percent",
                    "event_timestamp": "2026-01-01T12:00:00+00:00",
                }
            ]
        )
        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pandas(df), buf)
        s3 = FakeS3(
            {("normal-events", "year=2026/month=01/day=01/hour=12/a.parquet"): buf.getvalue()}
        )
        store = {}
        with mock.patch.object(self.etl.boto3, "client", return_value=s3):
            count = self.etl.extract_from_minio(**ti_context(store))

        self.assertEqual(count, 1)
        self.assertIn("raw_records", store)
        self.assertIn("cpu_usage", store["raw_records"])

    def test_archive_processed_is_idempotent_on_rerun(self):
        s3 = FakeS3(
            {
                ("normal-events", "year=2026/month=01/day=01/hour=12/a.parquet"): b"a",
                ("normal-events", "year=2026/month=01/day=01/hour=12/b.parquet"): b"b",
            }
        )
        with mock.patch.object(self.etl.boto3, "client", return_value=s3):
            self.etl.archive_processed(**ti_context({}))
            self.assertEqual(
                set(s3.objects),
                {
                    ("etl-processed", "archived/year=2026/month=01/day=01/hour=12/a.parquet"),
                    ("etl-processed", "archived/year=2026/month=01/day=01/hour=12/b.parquet"),
                },
            )

            # second run is a no-op: source is empty, archive untouched
            self.etl.archive_processed(**ti_context({}))
            self.assertEqual(len(s3.objects), 2)


if __name__ == "__main__":
    unittest.main()
