# ACIT 3855 — Telemetry Microservices Platform

Event-driven telemetry pipeline with Kafka (Redpanda) buffering, CQRS-style read/write separation, fault-tolerant workers, and a full observability stack (Prometheus, Loki, Alloy, Grafana).

---

## 1. System Architecture Overview

```
                         ┌────────────────── Observability ──────────────────┐
                         │  Alloy ──► Loki          Prometheus ◄── Redpanda  │
                         │    │                         │        :9644       │
                         │    └──────────► Grafana ◄────┘                    │
                         └───────────────────────────────────────────────────┘

  Clients / JMeter
        │
        │  POST /reports/cpu
        │  POST /reports/disk-latency
        ▼
┌───────────────────┐     produce      ┌────────────────────────────┐
│     Receiver      │ ───────────────► │   Redpanda (Kafka)         │
│  localhost:8080   │                  │  topics:                   │
│  /ui  /status     │                  │    cpu_reports             │
└───────────────────┘                  │    disk_latency_reports    │
                                       │  internal: redpanda:9092   │
                                       └─────────────┬──────────────┘
                                                     │ consume
                                                     ▼
                                       ┌────────────────────────────┐
                                       │     Storage Worker         │
                                       │  (manual offset commits)   │
                                       └─────────────┬──────────────┘
                                                     │ INSERT
                                                     ▼
                                       ┌────────────────────────────┐
                                       │   MySQL (telemetry_db)     │
                                       │   internal: db:3306        │
                                       └─────────────▲──────────────┘
                                                     │ SELECT (read-only)
                                                     │
  ┌──────────────────┐     poll GET /reports/*     ┌─┴──────────────────────────┐
  │    Processing    │ ◄────────────────────────── │   Storage API (read-only)  │
  │ localhost:8100   │                             │   internal: storage:8090   │
  │ /stats  /status  │                             │   GET /reports/cpu         │
  │ stats.json vol   │                             │   GET /reports/disk-latency│
  └──────────────────┘                             └────────────────────────────┘
```

### Why write/read decoupling?

Writes are asynchronous: the receiver acknowledges ingestion after publishing to Redpanda, so client load is absorbed by the Kafka buffer when MySQL or workers are slow/down. Reads are served separately: the read-only Storage API queries MySQL for polling, and Processing maintains a durable `stats.json` snapshot so `/stats` stays available even when upstream services degrade. This CQRS-inspired split avoids coupling ingest latency to analytics queries and enables independent scaling/failure domains for producers, consumers, and readers.

---

## 2. Service Ports, URLs & Credentials Reference

Compose project directory: `ACIT3855` → default project name **`acit3855`**.  
Named volumes: `acit3855_db_data`, `acit3855_processing_data`, `acit3855_redpanda`, `acit3855_grafana-storage`.

| Service | Host URL / Port | Internal Docker Address | Purpose & Credentials |
|---|---|---|---|
| **receiver** | http://localhost:8080 · UI http://localhost:8080/ui · Health http://localhost:8080/status | `receiver:8080` | Ingest API; publishes to Kafka topics `cpu_reports` / `disk_latency_reports` |
| **storage** | *Not published to host* | http://storage:8090 · `/status` · `/reports/cpu` · `/reports/disk-latency` | Read-only query API for Processing; returns `503` if MySQL is down |
| **storage-worker** | *No HTTP port* | N/A (background consumer) | Kafka → MySQL writer; group `storage_worker_group` |
| **processing** | http://localhost:8100 · Stats http://localhost:8100/stats · Health http://localhost:8100/status | `processing:8100` · stats file `/app/data/stats.json` | Polls Storage every 5s; serves cumulative stats |
| **db** | *Not published to host* | `db:3306` | MySQL 8 · DB `telemetry_db` · user `telemetry_user` / `telemetry_password` · root `telemetry_root_password` |
| **redpanda** | *Kafka/admin not published to host* (advertise external `localhost:19092` configured, but no `ports:` mapping) | Kafka `redpanda:9092` · Admin/metrics `redpanda:9644` · Schema Registry `redpanda:8081` · Pandaproxy `redpanda:8082` | Kafka-compatible broker; topics auto-created |
| **redpanda-console** | http://localhost:8085 | `redpanda-console:8080` → brokers `redpanda:9092` | Web UI for topics, consumers, messages |
| **prometheus** | http://localhost:9090 · Targets http://localhost:9090/targets | `prometheus:9090` scrapes `redpanda:9644` every 5s | Metrics store / PromQL |
| **loki** | http://localhost:3100 | `loki:3100` · push `http://loki:3100/loki/api/v1/push` | Log aggregation |
| **alloy** | http://localhost:12345 | `alloy:12345` | Ships Docker container logs to Loki via docker.sock |
| **grafana** | http://localhost:3000 | `grafana:3000` | Dashboards · login **admin** / **password** · Infinity plugin preinstalled |

### Quick start

```powershell
cd C:\Users\final\Documents\ACIT3855
docker compose up --build -d
```

Useful endpoints after startup:

```powershell
curl.exe http://localhost:8080/status
curl.exe http://localhost:8100/status
curl.exe http://localhost:8100/stats
curl.exe http://localhost:9090/api/v1/targets
```

---

## 3. Fault Tolerance & Resilience Patterns Implemented

### Asynchronous buffering (Redpanda)

- Receiver no longer POSTs synchronously to Storage.
- Events are published to **`cpu_reports`** and **`disk_latency_reports`**.
- Storage Worker consumes and persists to MySQL, absorbing backpressure in the broker.

### Receiver (`server-telemetry-receiver`)

- **Idempotent producer:** `enable_idempotence=True`, `request_timeout_ms=10000`, `retry_backoff_ms=250`, `linger_ms=5`.
- **Startup resilience:** `start_producer()` retries forever on `KafkaConnectionError` / connection errors with exponential backoff (`1s → 30s` cap).
- **Runtime degraded mode:** `asyncio.wait_for(send_and_wait(...), timeout=5)` — on `KafkaError` or timeout, returns HTTP **`503`** with `{"error": "Kafka service temporarily unavailable"}` instead of crashing.
- Compose `depends_on: redpanda` without `service_healthy`, so the container can boot and retry independently.

### Storage Worker (`storage/worker.py`)

- **Manual offsets:** `enable.auto.commit: False`; `consumer.commit(msg, asynchronous=False)` only after a successful DB write (or intentional skip).
- **Idempotent inserts:** `trace_id` is `unique=True, nullable=False` on both report tables — duplicate retries raise `IntegrityError`, are rolled back, logged as skipped, and the offset is still committed.
- **MySQL outage retry:** `OperationalError` → rollback, warn, exponential backoff up to 30s, **do not** advance Kafka offset until MySQL recovers.
- **Malformed messages:** JSON/UTF-8 decode failures are logged, offset committed, and skipped (poison-pill protection).
- **Connection health:** SQLAlchemy `pool_pre_ping=True`.
- **Graceful stop:** `SIGTERM` → `KeyboardInterrupt`; Compose `stop_grace_period: 10s` to avoid `SIGKILL` during clean shutdown.

### Storage API (`storage/app.py` — read-only)

- POST ingest routes removed; only `GET /status`, `GET /reports/cpu`, `GET /reports/disk-latency` (`after` filters on `date_created`).
- On `OperationalError` / `DBAPIError`, handlers return HTTP **`503`** with `{"error": "Database temporarily unavailable"}`.
- Startup continues in degraded mode if MySQL is initially unreachable.

### Processing (`processing/app.py`)

- Polls Storage every `POLL_INTERVAL_SECONDS` (default **5**).
- On `httpx.RequestError` / `httpx.HTTPStatusError` (including Storage `503`), logs one warning and **skips the cycle**, preserving in-memory `last_*_timestamp` and totals so polling resumes without double-counting.
- Atomic stats writes: write `stats.json.tmp` then `Path.replace()` to `/app/data/stats.json` (Compose volume `processing_data`).
- `GET /stats` returns **`503`** if the stats file cannot be read/parsed (`OSError` / `JSONDecodeError`).

### Observability

| Layer | Role |
|---|---|
| **Prometheus** | Scrapes Redpanda admin metrics at `redpanda:9644` every 5s — use PromQL for partition offsets / consumer lag |
| **Alloy** | Discovers Compose containers via Docker socket; relabels `container` + `service`; ships logs to Loki |
| **Loki** | Stores container logs for live `search_filter` / LogQL queries in Grafana |
| **Grafana** | UI at `:3000`; Infinity datasource can call Processing `http://processing:8100/stats` (or host URL from the browser); MySQL / Prometheus / Loki datasources for Stat panels |

---

## 4. Chaos Testing & Live Demo Runbook

> Run all commands from `C:\Users\final\Documents\ACIT3855` unless noted.  
> Keep JMeter pointed at **http://localhost:8080** (`POST /reports/cpu` and `POST /reports/disk-latency`).

### Reset telemetry data before a demo (keep Grafana dashboards)

Deletes MySQL rows, Processing stats, and Redpanda topic data — **does not** remove `grafana-storage`.

```powershell
cd C:\Users\final\Documents\ACIT3855
docker compose down
docker volume rm acit3855_db_data acit3855_processing_data acit3855_redpanda
docker compose up -d
```

Confirm volumes:

```powershell
docker volume ls | Select-String acit3855
```

### Chaos Scenario 1 — MySQL outage (async buffer absorbs writes)

```powershell
# 1) Start load (JMeter against localhost:8080), then stop DB
docker compose stop db

# Expect:
# - Receiver still publishes → JMeter ~0% errors
# - storage-worker retries / lag climbs (Redpanda Console or PromQL)
# - GET via Processing may show Storage 503 warnings; /stats keeps prior totals

# 2) Restore DB
docker compose start db

# Expect:
# - Worker drains backlog
# - Consumer lag → 0
# - Row counts catch up with zero loss (unique trace_id prevents dupes)
```

### Chaos Scenario 2 — Kafka / Redpanda outage (receiver degrades, reads survive)

```powershell
docker compose stop redpanda

# Expect:
# - POST /reports/* → HTTP 503 {"error":"Kafka service temporarily unavailable"}
# - http://localhost:8100/stats still serves last good snapshot (read path)

docker compose start redpanda
# Expect: receiver producer reconnects; ingest resumes
```

### Zero-data-loss SQL audit

Compare MySQL table counts to Processing `/stats` (and optionally Redpanda Console message counts).

```powershell
# Processing view of totals
curl.exe http://localhost:8100/stats

# MySQL row counts (runs inside the db container)
docker compose exec db mysql -utelemetry_user -ptelemetry_password telemetry_db -e "SELECT (SELECT COUNT(*) FROM cpu_reports) AS cpu_rows, (SELECT COUNT(*) FROM disk_latency_reports) AS disk_rows;"
```

Optional uniqueness check (should return 0 duplicate `trace_id`s):

```powershell
docker compose exec db mysql -utelemetry_user -ptelemetry_password telemetry_db -e "SELECT 'cpu' AS tbl, COUNT(*) - COUNT(DISTINCT trace_id) AS dupes FROM cpu_reports UNION ALL SELECT 'disk', COUNT(*) - COUNT(DISTINCT trace_id) FROM disk_latency_reports;"
```

### Handy observability checks during demos

```powershell
# Prometheus scrape health
start http://localhost:9090/targets

# Redpanda Console (topics / consumer groups)
start http://localhost:8085

# Grafana (admin / password)
start http://localhost:3000

# Alloy UI
start http://localhost:12345
```

Example PromQL ideas (Redpanda metrics; metric names vary by version — explore in Prometheus → Graph):

- Consumer lag / offset progress for `cpu_reports` and `disk_latency_reports`
- Partition high-water marks vs committed offsets during Scenario 1

---

## Project Layout (high level)

```
ACIT3855/
├── docker-compose.yml
├── observability/
│   ├── prometheus.yml
│   └── config.alloy
├── server-telemetry-receiver/   # ingest → Kafka
├── storage/                     # read API + worker.py consumer
├── processing/                  # poll + /stats
└── README.md
```
