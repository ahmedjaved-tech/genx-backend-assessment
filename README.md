# Webhook Ingestion Service: Backend Technical Assessment

## Context
Our webhook ingestion service is dropping requests and timing out health checks during traffic spikes, and downstream partners are reporting duplicate events whenever their webhook sender retries after a slow response.

Your goal is to diagnose the root causes under realistic concurrent load and refactor the service so it handles traffic spikes reliably and idempotently.

## Setup
Requires Python 3.11+ (SQLite ≥ 3.35, which every official Python 3.11+ build ships).

```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -e ".[dev]"
```

## Running the Benchmark & Chaos Harness
The test suite starts both the FastAPI ingestion service and a mock flaky downstream receiver (`mock_downstream.py`), then simulates a 60-request burst containing duplicate retries while continuously probing `/health`:

```bash
pytest -v -s
```

*(Note: On the initial codebase, `pytest` is expected to fail. It passes on this branch.)*

Test files:
- `tests/test_burst_load.py`: the provided acceptance test (unchanged).
- `tests/test_ingestion.py`: fast in-process tests with a scripted fake downstream: concurrent duplicates, retries on 503/timeouts/connection errors, no retry on 4xx, giving up after max attempts, bounded downstream concurrency, slow downstream doesn't slow the ack, PII redaction, recovery of pending events after a crash.
- `tests/test_health_during_processing.py`: keeps probing `/health` until every event is delivered (the burst test only probes while the ~60 ms burst is in flight).

## Running it manually
Two terminals (venv active in both):

```bash
uvicorn mock_downstream:app --port 9001
```

```bash
uvicorn app.main:app --port 8000
```

Send a webhook (run it twice, the second one is a duplicate):

```bash
curl -i -X POST localhost:8000/webhooks/ingest -H 'Content-Type: application/json' -H 'X-Idempotency-Key: demo-1' -d '{"event_id":"evt_1","tenant_id":"t1","content":"jane@example.com SSN 123-45-6789"}'
```

Check its delivery status, and what the downstream received:

```bash
curl -s localhost:8000/webhooks/demo-1
```

```bash
curl -s localhost:9001/stats
```

Configuration (env vars, all optional): `WEBHOOK_DB_PATH` (default `webhooks.db`), `DOWNSTREAM_URL`, `DELIVERY_WORKERS` (10), `CPU_WORKERS` (cores−1, max 4), `CPU_NICENESS` (10), `DOWNSTREAM_TIMEOUT` (10 s), `DELIVERY_MAX_ATTEMPTS` (10), `BACKOFF_BASE` (0.2 s), `BACKOFF_MAX` (30 s), `SHUTDOWN_GRACE` (3 s). See `app/config.py`.

If you have a `webhooks.db` from the original code, delete it: the schema changed.

## Design overview

```
POST /webhooks/ingest
  ├─ validate body + X-Idempotency-Key
  ├─ regex PII scrub (µs)
  ├─ INSERT ... ON CONFLICT(idempotency_key) DO NOTHING RETURNING   ← committed before the ack
  ├─ new key   → put row on asyncio.Queue → 202 Accepted
  └─ duplicate → 200 {"status": "duplicate", "event_status": ...}   (no new work)

DeliveryService (N asyncio worker tasks, N = max concurrent downstream calls)
  ├─ fingerprint (120k SHA-256 rounds) in a ProcessPoolExecutor   ← never on the event loop
  ├─ POST downstream via one shared httpx.AsyncClient (timeouts, pooled connections)
  │     retry 5xx/429/timeouts/connection errors, exponential backoff + full jitter
  └─ status: pending → delivered | failed (attempts + last_error recorded)

Startup: re-queue every 'pending' row (crash recovery).
Shutdown: drain queue for up to SHUTDOWN_GRACE s; unfinished rows stay 'pending'.
```

| File | Role |
|---|---|
| `app/main.py` | App factory, lifespan (DB, process pool, HTTP client, workers), endpoints |
| `app/worker.py` | Queue + workers: fingerprint → deliver → record status |
| `app/downstream.py` | One delivery attempt + retry loop with backoff/jitter |
| `app/database.py` | Single aiosqlite connection, WAL, UNIQUE idempotency key |
| `app/processor.py` | `scrub()` (cheap) and `fingerprint()` (CPU-bound) |
| `app/config.py` | Settings with env overrides |

Delivery guarantee: **at-least-once** to the downstream, de-duplicated on our side by idempotency key. See `DECISIONS.md` for the reasoning and trade-offs.

## Acceptance Criteria
1. **Event-Loop Responsiveness:** Every `GET /health` probe sent while burst traffic is in flight must respond in **< 50ms**.
2. **Fast Ingestion Acknowledgment:** `POST /webhooks/ingest` must acknowledge valid requests (`200` or `202`) with **p95 latency < 250ms**.
3. **Strict Idempotency:** Concurrent duplicate deliveries sharing the same `X-Idempotency-Key` must never produce duplicate database rows or duplicate downstream deliveries.
4. **Resilient Downstream Delivery:** Transient `503` errors from the downstream service must be retried safely so all unique events reach `"delivered"` status.

## Constraints
- **No external infrastructure:** Keep the solution self-contained using Python and SQLite (do not add Redis, Celery, RabbitMQ, or PostgreSQL).
- Complete `DECISIONS.md` explaining your root-cause diagnosis and architectural choices.
