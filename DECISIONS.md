# Architecture & Debugging Decisions

> **DRAFT** — prepared as notes; to be rewritten in my own words before submission.

Measured on an Apple M2 (8 cores), Python 3.13, with the same 60-request burst as `tests/test_burst_load.py`.

| | Original | After |
|---|---|---|
| HTTP status codes | 49–53 × 200, 7–11 × **500** | 30 × 202 + 30 × 200 |
| Ingest p95 | 3.6–4.8 s | ~45–55 ms (worst seen 97 ms) |
| Max `/health` during burst | ~2.4 s | ~20–27 ms (worst seen 36 ms) |
| Downstream accepted / unique | 49–53 / 30 (duplicates) | 30 / 30 |
| DB rows | 60 | 30 |

## 1. Root-Cause Diagnosis

- **Event-loop / CPU behavior:** `scrub_and_fingerprint` (120k SHA-256 rounds, ~43 ms) ran inside an `async def` handler, so it blocked the event loop. 60 requests ≈ 2.6 s of serial CPU; `/health` waited behind it (~2.4 s). A thread wouldn't fix it well: `hashlib` only releases the GIL for inputs > 2 KB and each round hashes 32 bytes, so threads fight the loop for the GIL. The handler also awaited the downstream call (≥ 250 ms) before answering, so ack latency included the partner's latency.
- **Concurrency & race conditions:** `X-Idempotency-Key` was required but never used, and the table had no unique constraint → 60 rows for 30 events and duplicate downstream deliveries. `mark_delivered` updated by `event_id`, so one copy's success marked both rows delivered — this *hid* failures (all 60 rows showed "delivered" despite the 500s). A downstream 503 became an unhandled exception → HTTP 500 → the sender retries → more duplicates (the exact symptom in the brief). If both copies failed, the row stayed `pending` forever: nothing retried or recovered it.
- **Resource & connection management:** a new SQLite connection per operation with default journal mode and no `busy_timeout` (risk of `database is locked` under concurrent writers); a new `httpx.AsyncClient` per request (no connection reuse, implicit 5 s timeout, no limit on concurrent downstream calls); deprecated `@app.on_event`, no shutdown handling, no logging.

## 2. Concurrency & Offloading Strategy

Three stages, each on the primitive that fits it:

1. **Acknowledgement (event loop):** validate → regex PII scrub (microseconds) → one `INSERT … RETURNING` → 202. The row is committed *before* the ack, so acknowledged events are durable. Scrubbing here means raw PII is never written to disk.
2. **CPU-bound fingerprint (`ProcessPoolExecutor`):** real parallelism and no GIL contention with the event loop. The pool is warmed at startup so process spawn cost doesn't land on the first burst. Size = cores − 1, capped at 4.
3. **Delivery (asyncio workers):** a fixed number of worker tasks read an `asyncio.Queue`. The worker count *is* the bound on in-flight downstream requests (no separate semaphore needed). One shared `httpx.AsyncClient` with explicit timeouts and a connection limit.

Alternatives considered:
- `asyncio.to_thread` for the hash — simpler, but GIL-bound for this workload; it would still slow `/health` and give no parallel speed-up.
- FastAPI `BackgroundTasks` — runs after the response in the same process with no concurrency bound, no retry policy, and no recovery: if the process dies, the task is gone. Also a sync background function runs in a threadpool → same GIL problem.
- Celery/RQ — ruled out by the constraints, and overkill here.

Retries: 5xx/429, timeouts and connection errors are retried with exponential backoff and **full jitter** (`random(0, min(cap, base·2ⁿ))`, base 0.2 s, cap 30 s, 10 attempts). Jitter avoids all failed events retrying in lock-step. Other 4xx are permanent → `failed` immediately.

Measurement note: even a burst against a no-op endpoint showed max `/health` of 27–48 ms on this laptop — most of the 50 ms budget is the harness's own 60 concurrent connections. So I also cut DB round trips on the hot path (`RETURNING`, queueing the row itself), which took the worst observed burst-time probe from 45 ms to 36 ms. My extra test that probes `/health` every 10 ms for the whole processing window saw rare single stalls (~150 ms, ~1 in 5 runs); similar stalls appeared in configurations with no CPU-pool load, so I believe it's OS scheduling noise, but I have not proven it. That test asserts p95 < 50 ms and max < 250 ms.

## 3. Idempotency & SQLite Concurrency

- `idempotency_key TEXT NOT NULL UNIQUE` and `INSERT … ON CONFLICT(idempotency_key) DO NOTHING RETURNING …`. SQLite serializes writers, so of two identical requests arriving at the same millisecond exactly one insert succeeds and gets a row back; the other gets nothing and is answered `200 duplicate` without doing any work. There is no check-then-insert window to race in.
- Only the request whose insert succeeded enqueues the event, so it is processed once per process; startup recovery runs before the server accepts requests.
- One long-lived `aiosqlite` connection: all statements run in order on its single thread, so no lock contention between our own writers. Autocommit (`isolation_level=None`) so every write is committed when the `await` returns.
- `PRAGMA journal_mode=WAL` (readers don't block the writer, fast commits), `synchronous=NORMAL` (safe against app crashes; a power loss can lose the last few commits — acceptable trade-off here, use `FULL` if not), `busy_timeout=5000` (wait instead of failing if another process holds the lock).
- Same key with a different payload: treated as a duplicate (original kept, warning logged). A stricter API could return `409`.
- Scope: we dedupe on the idempotency key, as the brief specifies, not on `event_id`.

## 4. Failure Modes & Production Trade-offs

- **Downstream unreachable for 60 s:** acks are unaffected (they never touch the downstream). Every row is safely `pending` in SQLite. Each event retries with capped exponential backoff; 10 attempts with a 30 s cap span roughly 1–2 minutes with jitter, so most events survive a 60 s outage. Events whose attempts run out become `failed` with `last_error` (visible via `GET /webhooks/{key}`) — they are not lost but need a re-drive. While all 10 workers are backing off, new events queue up in memory and in the DB (natural back-pressure on the downstream). With more time: a circuit breaker so we stop hammering a dead downstream, a periodic sweeper that re-queues `failed`/stale rows, and honouring `Retry-After`.
- **Process crashes 50 ms after acknowledging:** the row was committed before the 202, so it survives. On restart, every `pending` row is re-queued and delivered. If the crash happened *after* the downstream accepted but *before* we marked the row delivered, it will be delivered again → **at-least-once**. We send `Idempotency-Key` downstream so a real partner can dedupe; true exactly-once needs the downstream's cooperation.
- **`--workers 4`:** the DB-level dedupe still holds (UNIQUE constraint across processes; WAL + `busy_timeout` handle the cross-process locking, though SQLite still has a single writer). What breaks first is **startup recovery**: each worker process re-queues *all* `pending` rows at startup, so rows in flight in another process could be delivered twice, and each process would spawn its own CPU pool (4 × 4 processes on the box). The fix is to claim rows atomically (e.g. `UPDATE … SET status='processing', owner=?, lease_until=? WHERE status='pending' … RETURNING`) with a lease that expires so crashed workers' rows get picked up — i.e. turn the table into a proper work queue. Beyond one machine, SQLite itself becomes the limit and you'd move to Postgres (`SELECT … FOR UPDATE SKIP LOCKED`) or a real queue.

**What I'd do with more time / in production:** lease-based row claiming (above), a dead-letter view + re-drive endpoint, a circuit breaker, metrics (queue depth, delivery latency, attempts, failure rate) and health that reports queue depth, a retention job for old delivered rows, request-size limits, and a load test on the target hardware rather than a laptop.
