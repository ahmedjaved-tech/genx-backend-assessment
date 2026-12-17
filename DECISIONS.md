# Architecture & Debugging Decisions

I measured everything with the same 60 request burst the test uses, on an Apple M2 laptop with Python 3.13.

| | Before | After |
|---|---|---|
| Responses | 7 to 11 of them were HTTP 500 | all 200 or 202 |
| Ingest p95 | 3.6 to 4.8 s | about 50 ms |
| Slowest `/health` during the burst | about 2.4 s | 19 to 27 ms (worst seen 36 ms) |
| Downstream deliveries for 30 events | 49 to 53 | 30 |
| DB rows for 30 events | 60 | 30 |

## 1. Root-Cause Diagnosis

- **Event-loop / CPU behavior:** The fingerprint function does 120,000 SHA-256 rounds, about 43 ms of pure CPU, and it ran directly inside an `async def` handler. That blocks the event loop, so 60 requests meant roughly 2.6 s where the server could do nothing else, and `/health` sat in the queue for about 2.4 s. On top of that, the handler waited for the downstream call (250 ms or more) before replying, so a slow partner made every webhook slow.
- **Concurrency & race conditions:** The idempotency key was required but never used, and the table had no unique constraint, so every retry became a new row and a new delivery. `mark_delivered` updated by `event_id`, which meant one copy succeeding marked both copies as delivered. That hid real failures: all 60 rows said "delivered" even though some requests had failed. A downstream 503 also crashed the handler into a 500, which makes the sender retry, which creates more duplicates. That is exactly the symptom in the brief. If both copies failed, the row stayed `pending` forever because nothing ever retried it.
- **Resource & connection management:** Every DB call opened a fresh SQLite connection with default settings and no busy timeout, which risks `database is locked` under load. Every request also created a new HTTP client, so there was no connection reuse, no explicit timeout and no limit on how many calls hit the downstream at once. There was no shutdown handling and no logging.

## 2. Concurrency & Offloading Strategy

I split the work into three parts and gave each one the tool that suits it.

1. **Acknowledging the webhook (event loop).** The handler validates the request, scrubs PII with the regexes (microseconds), inserts one row and returns 202. The row is committed before we reply, so anything we acknowledge is already safe on disk. Scrubbing here also means raw PII is never stored.
2. **The CPU heavy fingerprint (`ProcessPoolExecutor`).** Separate processes give real parallelism and never compete with the event loop. I warm the pool up at startup so the cost of starting processes doesn't land on the first burst.
3. **Delivery (asyncio worker tasks).** A fixed set of 10 workers reads from an `asyncio.Queue`. Because there are exactly 10 workers, there are never more than 10 downstream calls in flight, so I didn't need a separate semaphore. They share one `httpx.AsyncClient` with explicit timeouts.

Why not the alternatives:
- **`asyncio.to_thread`:** simpler, but `hashlib` only releases the GIL for inputs over 2 KB and each round here hashes 32 bytes. The threads would fight the event loop for the GIL, so `/health` would still suffer and there'd be no real speed up.
- **FastAPI `BackgroundTasks`:** it has no concurrency limit, no retries and no recovery. If the process dies, the task is simply gone. A sync background function also runs in a thread, so the GIL problem comes back.
- **Celery or RQ:** not allowed by the constraints, and more than this problem needs.

Retries cover 5xx, 429, timeouts and connection errors. I use exponential backoff with full jitter (a random wait between 0 and `min(30s, 0.2s × 2^n)`, up to 10 attempts), so failed events don't all retry at the same instant. Any other 4xx means the request itself is wrong, so it is marked `failed` straight away.

One thing I found while measuring: even a burst against an endpoint that does nothing at all gave `/health` times of 27 to 48 ms on my laptop. Most of the 50 ms budget is the cost of the test opening 60 connections at once. So I also trimmed database round trips on the request path (`INSERT ... RETURNING`, and putting the row itself on the queue), which brought the worst probe down from 45 ms to 36 ms. I also wrote a stricter test that checks `/health` every 10 ms until all events are delivered. It occasionally saw a single slow probe of around 150 ms. I saw the same kind of spike in setups with no CPU work running, so I think it's the laptop's scheduler, but I haven't proven that. That test checks p95 under 50 ms and max under 250 ms.

A final check from a fresh clone caught the provided test failing 2 out of 5 times, with single probes at 51 ms and 130 ms. Two small changes fixed it: the CPU pool now runs at a lower OS priority (`os.nice(10)`), and the app calls `gc.freeze()` after startup so the garbage collector doesn't scan all the startup objects in the middle of a burst. After that, the provided test passed 20 out of 20 runs. It still only has about 15 ms of margin on a busy laptop, which is worth knowing.

## 3. Idempotency & SQLite Concurrency

- The table has `idempotency_key TEXT NOT NULL UNIQUE`, and the insert is `INSERT ... ON CONFLICT(idempotency_key) DO NOTHING RETURNING ...`. SQLite only lets one write happen at a time, so if two identical requests arrive in the same millisecond, exactly one insert succeeds and gets the row back. The other gets nothing, is answered with 200 "duplicate", and does no work. There's no "check, then insert" gap for a race to slip through.
- Only the request whose insert succeeded puts the event on the queue, so each event is processed once. Recovery of old pending rows happens at startup, before the server takes any requests.
- I use one long lived `aiosqlite` connection. All statements run in order on its single thread, so my own writes never fight each other for the lock. It runs in autocommit mode, so each write is committed by the time the `await` returns.
- Settings: `journal_mode=WAL` so reads don't block writes and commits are quick, `synchronous=NORMAL` which is safe if the app crashes (a power cut could lose the last few commits, and `FULL` fixes that at some speed cost), and `busy_timeout=5000` so another process holding the lock causes a wait instead of an error.
- If the same key comes in with a different payload, I keep the original and log a warning. A stricter API could return 409 instead.
- I dedupe on the idempotency key, as the brief asks, not on `event_id`.

## 4. Failure Modes & Production Trade-offs

- **Downstream unreachable for 60 seconds:** Webhooks are still acknowledged quickly, because the request path never touches the downstream. Every event waits safely as `pending` in SQLite and keeps retrying with growing waits. With 10 attempts and a 30 s cap, that covers roughly one to two minutes, so most events get through once the downstream is back. Any event that runs out of attempts is marked `failed` with the last error, so it isn't lost, but someone would need to resend it. While the workers are backing off, new events simply queue up, which also stops us from hammering a service that's down. With more time I'd add a circuit breaker, a periodic job that re-queues failed rows, and support for `Retry-After`.
- **Process crashes 50 ms after acknowledging:** The row was committed before the 202 went out, so it survives. On restart, every `pending` row goes back on the queue and gets delivered. The one edge case is a crash after the downstream accepted the event but before we marked it delivered. Then it gets sent again, so delivery is at least once, not exactly once. We send an `Idempotency-Key` header so a real partner can dedupe on their side.
- **Running with `--workers 4`:** Duplicate rows are still impossible because the unique constraint works across processes. What breaks first is startup recovery: every process would re-queue every pending row, so an event already in flight in one process could be sent again by another. You'd also get four separate CPU pools on the same machine. The fix is to have each process claim rows atomically, for example `UPDATE ... SET status='processing', owner=?, lease_until=? WHERE status='pending' ... RETURNING`, with a lease that expires so rows held by a crashed process get picked up again. Past a single machine, SQLite becomes the limit and I'd move to Postgres with `SELECT ... FOR UPDATE SKIP LOCKED`, or a real queue.

**With more time, or before production:** row claiming with leases, a way to view and resend failed events, a circuit breaker, metrics (queue depth, delivery time, attempts, failure rate), cleanup of old delivered rows, request size limits, and load testing on the real hardware instead of a laptop.
