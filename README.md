# Streaming Anomaly Detection with ETL Pipeline

A real-time streaming pipeline that ingests synthetic metrics, detects anomalies in-stream using z-score over a rolling window baseline, and feeds the results into a lakehouse/warehouse-style ETL layer backed by Kafka, Faust, MinIO (S3), Airflow, and TimescaleDB.

## Architecture

```
                         ┌────────────────────────────────────────────┐
                         │                 Kafka UI                   │  :8080
                         └───────────────────┬────────────────────────┘
                                             │
┌─────────────┐   raw-metrics   ┌────────────▼───────────┐
│  Producer   │ ─────────────► │        Kafka           │
│ (synthetic  │                 │  raw-metrics           │
│  metrics)   │                 │  anomalies             │
└─────────────┘                 │  normal-events         │
                                └───┬───────────┬────────┘
                                    │           │
                     normal-events  │           │  anomalies
                                    ▼           ▼
                           ┌────────────┐  ┌──────────────┐
                           │ Faust      │  │ anomaly_sink │
                           │ worker     │  │  (py script) │
                           │ (RocksDB   │  └──────┬───────┘
                           │  state)    │         │
                           └──────┬─────┘         ▼
                                  │          TimescaleDB
                                  │        anomaly_events
                                  ▼
                        ┌─────────────────┐
                        │  normal_sink    │
                        │ (py script)     │
                        └────────┬────────┘
                                 ▼
                          MinIO (S3)
                         normal-events
                           *.parquet
                                 │
                                 ▼
                        ┌─────────────────┐    etl-processed / archived
                        │  Airflow DAGs   │ ────────────────────────────►
                        │  - etl_pipeline │
                        │  - data_quality │    TimescaleDB
                        │  - anomaly_report│  etl_metric_summaries
                        └─────────────────┘  data_quality_log
                                             anomaly_reports
```

### Flow
1. **Producer** (`producer/producer.py`) emits synthetic metrics (`cpu_usage`, `api_latency`, `order_volume`) across 5 hosts with daily seasonality, Gaussian noise, injected spikes, ~5% late arrivals, and a unique `event_id` per event for idempotent downstream processing.
2. **Faust worker** (`faust_app/app.py`) consumes `raw-metrics`, maintains per `metric:host` windowed statistics in a RocksDB-backed state store, builds a weighted baseline from the last 10 windows, flags events with `|z-score| > 3.0` as anomalies, and skips already-seen `event_id`s so Kafka redeliveries do not double-count state.
3. **normal_sink** (`sinks/normal_sink.py`) writes non-anomalous events to MinIO as partitioned Parquet files. Object keys are content-addressed, so retried batches overwrite the same object instead of creating duplicates.
4. **anomaly_sink** (`sinks/anomaly_sink.py`) persists anomalous events to TimescaleDB (`anomaly_events` + `raw_metrics` flag) through the `processed_events` idempotency ledger, so replays do not insert duplicates.
5. **Airflow DAGs** run on a schedule:
   - `etl_pipeline` (every 15 min) — extract Parquet from MinIO → clean/aggregate into 15-min summaries → load into `etl_metric_summaries` → archive processed files.
   - `data_quality_check` (every 30 min) — schema, null-rate, and value-range checks logged to `data_quality_log`.
   - `anomaly_report` (hourly) — rolls up anomalies into `anomaly_reports`.

## Prerequisites

- Docker + Docker Compose
- Python 3.11 (for running the producer/sink scripts on your Mac)

## Quick Start

### 1. Start the infrastructure

```bash
docker compose up -d --build
```

This brings up Zookeeper, Kafka, Kafka UI, MinIO, TimescaleDB, Airflow (webserver + scheduler), and the Faust worker. Topic creation, bucket creation, and the TimescaleDB schema are handled by one-shot init containers.

### 2. Verify health

```bash
docker compose ps          # all services Up, init containers Exited (0)
docker logs -f faust-worker  # should show "Worker ready" then processing events
```

### 3. Produce metrics and run the sinks (from your Mac)

```bash
# terminal 1 — generate data
python producer/producer.py

# terminal 2 — write normal events to MinIO (Parquet)
python sinks/normal_sink.py

# terminal 3 — write anomalies to TimescaleDB
python sinks/anomaly_sink.py
```

> If you use a virtualenv, activate it first: `source .venv311/bin/activate`

### 4. Trigger the ETL

```bash
docker exec airflow-webserver airflow dags trigger etl_pipeline
docker exec airflow-webserver airflow dags trigger data_quality_check
docker exec airflow-webserver airflow dags trigger anomaly_report
```

## Live Dashboard

A self-contained **command-center dashboard** (`dashboard/`) that visualizes the whole pipeline in real time — an animated flow diagram with data particles traveling through each stage, live metric charts, an anomaly feed, Kafka lag, TimescaleDB/MinIO counts, and Airflow DAG status.

![dashboard](https://img.shields.io/badge/status-live-brightgreen)

```bash
python dashboard/server.py        # serves http://localhost:8082
```

Open http://localhost:8082 while the producer (and optionally the sinks) are running. The dashboard is stdlib-only on the backend and dependency-free on the frontend (vanilla canvas + Server-Sent Events) — no npm, no build step.

It pulls live data from:
- **Kafka** — subscribes to `raw-metrics` / `anomalies` / `normal-events` and streams each event to the browser; also reads topic end-offsets and sink consumer-group lag.
- **TimescaleDB** — row counts per table and the most recent anomalies (`localhost:5433`).
- **MinIO** — object counts for `normal-events` and `etl-processed`.
- **Airflow REST API** — latest run state for the three DAGs (requires the API basic-auth backend enabled on the webserver, already set in `docker-compose.yml`).

## Ports & Credentials

| Service      | Port | URL / Credentials                              |
|--------------|------|------------------------------------------------|
| Kafka UI     | 8080 | http://localhost:8080                          |
| Airflow      | 8081 | http://localhost:8081 — `admin` / `admin`      |
| Dashboard    | 8082 | http://localhost:8082                          |
| MinIO API    | 9000 | `minio_admin` / `minio_password`               |
| MinIO Console| 9001 | http://localhost:9001                          |
| Kafka broker | 9092 | `localhost:9092`                               |
| TimescaleDB  | 5433 | `pipeline_user` / `pipeline_pass`, db `metrics_db` |
| Faust metrics| 9090 | `http://localhost:9090/metrics` (Prometheus)   |
| Anomaly sink | 9101 | `http://localhost:9101/metrics` (Prometheus)   |
| Normal sink  | 9102 | `http://localhost:9102/metrics` (Prometheus)   |
| Dashboard    | 8082 | `http://localhost:8082/metrics` (Prometheus)   |

> **Note:** TimescaleDB is exposed on host port **5433** (not 5432) to avoid conflicting with a local Homebrew PostgreSQL. Inside the Docker network it is reached as `timescaledb:5432`. The Airflow DAGs and the Faust worker already use the internal hostname; only host-side scripts (e.g. `sinks/anomaly_sink.py`) connect via `localhost:5433`.

## Storage Layout

**Kafka topics:** `raw-metrics`, `anomalies`, `normal-events`, `dead-letter`

**MinIO buckets:**
- `normal-events` — incoming Parquet files (partitioned `year=…/month=…/day=…/hour=…`)
- `etl-processed` — archived Parquet after ETL processing
- `anomaly-reports` — (reserved)

**TimescaleDB tables (`metrics_db`):**
- `raw_metrics` — hypertable of all metrics, `is_anomaly` flag
- `anomaly_events` — hypertable of detected anomalies with baseline/z-score context
- `etl_metric_summaries` — 15-min aggregates written by the ETL DAG (unique per `time, metric_name, host`)
- `data_quality_log` — quality check results
- `anomaly_reports` — hourly anomaly rollups
- `processed_events` — idempotency ledger of persisted anomaly `event_id`s
- `anomaly_rate_5min` — continuous aggregate over `anomaly_events`

## Project Layout

```
├── producer/producer.py        # synthetic metric generator
├── faust_app/                  # Faust stream processor (RocksDB state)
│   ├── app.py
│   └── Dockerfile
├── sinks/
│   ├── anomaly_sink.py         # anomalies → TimescaleDB
│   └── normal_sink.py          # normal events → MinIO Parquet
├── dashboard/                  # live pipeline visualization
│   ├── server.py               # stdlib HTTP + SSE backend
│   └── static/                 # HTML/CSS/JS frontend (no deps)
├── airflow/dags/               # Airflow DAGs (ETL, quality, reporting)
├── infra/timescale_init.sql    # TimescaleDB schema + policies
├── monitoring/                 # (reserved)
├── tests/                      # unit + idempotency tests (stdlib unittest)
└── docker-compose.yml          # full stack definition
```

## Configuration Notes

- Anomaly detection: 60s windows, 30s grace for late arrivals, baseline over last 10 windows, z-score threshold `3.0` — all configurable in `faust_app/app.py`.
- The Faust worker persists its state to the `rocksdb_data` volume (`anomaly-detector-data`), so it recovers window history (and seen event IDs) across restarts.
- Idempotency: producer events carry a UUID `event_id`; Faust skips duplicate IDs (last 1000 per `metric:host`); Kafka consumers commit offsets manually only after successful writes; anomaly sink dedups via `processed_events`; normal sink uses content-addressed Parquet keys; ETL load uses `WHERE NOT EXISTS` plus a unique index.

## Tests

Unit tests use only the standard library `unittest` runner and mock out Kafka, TimescaleDB, MinIO, and Airflow:

```bash
python -m unittest discover -s tests -v
```

Coverage includes producer event generation, Faust window/baseline/anomaly logic + duplicate replay handling + dead-lettering, anomaly sink transactional/idempotent writes, normal sink deterministic Parquet keys, and ETL transform/load/archive idempotency.

## Prometheus Metrics

Each pipeline component exposes a Prometheus text-format metrics endpoint:

| Component | Endpoint | Port |
|-----------|----------|------|
| Faust worker | `http://localhost:9090/metrics` | 9090 |
| Anomaly sink | `http://localhost:9101/metrics` | 9101 |
| Normal sink | `http://localhost:9102/metrics` | 9102 |
| Dashboard | `http://localhost:8082/metrics` | 8082 |

### Faust worker metrics

**Counters:**
- `faust_events_processed_total{topic,metric_name,host}` — total events processed
- `faust_anomalies_detected_total{metric_name,host}` — anomalies detected
- `faust_normal_events_total{metric_name,host}` — normal events routed
- `faust_warmup_events_total{metric_name,host}` — events during warmup (no baseline yet)
- `faust_late_arrivals_total{metric_name,host}` — late-arriving events
- `faust_processing_errors_total{error_type}` — processing errors
- `faust_dead_letters_total{error_type}` — events routed to the dead-letter topic
- `faust_duplicates_skipped_total{metric_name,host}` — duplicate events skipped by identity
- `faust_anomaly_by_direction_total{metric_name,host,direction}` — anomalies by direction (positive/negative z-score)
- `faust_window_rollovers_total{metric_name,host}` — window rollover events

**Histograms (distributions):**
- `faust_processing_duration_seconds{metric_name,host}` — per-event processing time
- `faust_zscore_distribution{metric_name,host}` — z-score value distribution

**Gauges:**
- `faust_baseline_mean{metric_name,host}` — current weighted baseline mean
- `faust_baseline_stddev{metric_name,host}` — current weighted baseline stddev
- `faust_baseline_windows_used{metric_name,host}` — windows in current baseline
- `faust_state_keys` — number of metric:host keys in state

### Sink metrics

**Anomaly sink (`anomaly_sink`):**
- `anomaly_sink_consumed_total` — total consumed
- `anomaly_sink_consumed_by_metric_total{metric_name,host}` — consumed by metric:host
- `anomaly_sink_inserted_total` — total inserted into TimescaleDB
- `anomaly_sink_duplicates_skipped_total` — duplicate anomaly events skipped
- `anomaly_sink_db_latency_seconds` — DB commit latency per batch (histogram)
- `anomaly_sink_batch_size` — events per DB commit batch (histogram)
- `anomaly_sink_pending_batch` — events waiting in buffer (gauge)
- `anomaly_sink_errors_total{error_type}` — errors

**Normal sink (`normal_sink`):**
- `normal_sink_consumed_total` — total consumed
- `normal_sink_consumed_by_metric_total{metric_name,host}` — consumed by metric:host
- `normal_sink_parquet_writes_total` — Parquet files written
- `normal_sink_records_written_total` — total records written
- `normal_sink_parquet_latency_seconds` — Parquet write latency per batch (histogram)
- `normal_sink_batch_size` — events per Parquet write batch (histogram)
- `normal_sink_pending_batch` — events waiting in buffer (gauge)
- `normal_sink_errors_total{error_type}` — errors

### Dashboard metrics

**Counters:**
- `dashboard_snapshots_total` — state snapshots broadcast
- `dashboard_events_broadcast_total{kind}` — live events broadcast (kind: raw/normal/anomaly)
- `dashboard_sse_connects_total` — SSE client connections
- `dashboard_sse_disconnects_total` — SSE client disconnections
- `dashboard_api_errors_total{source}` — errors from kafka/timescaledb/minio/airflow

**Histograms (distributions):**
- `dashboard_snapshot_duration_seconds` — time to collect a full snapshot
- `dashboard_event_end_to_end_latency_seconds` — event creation → broadcast latency

**Gauges:**
- `dashboard_sse_clients` — connected SSE clients

### Scraping with Prometheus

A scrape config is provided at `monitoring/prometheus.yml`. Run Prometheus locally:

```bash
prometheus --config.file=monitoring/prometheus.yml
```

Then open the Prometheus UI at http://localhost:9090 and query any of the counters above.

> **Note:** The Faust worker runs inside Docker (port 9090 exposed via `docker-compose.yml`). The sinks and dashboard run locally on your Mac, so their metrics endpoints are available at `localhost:9101`, `localhost:9102`, and `localhost:8082` respectively when those processes are running.
