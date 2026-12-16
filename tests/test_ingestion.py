"""
Focused, in-process tests for idempotency, retries, failure handling and recovery.

The app runs in-process (ASGITransport + its real lifespan, real SQLite file, real
process pool). Only the downstream is faked, with httpx.MockTransport, so each test
controls exactly what the downstream returns.
"""

import asyncio
import time
from contextlib import asynccontextmanager

import httpx

from app.config import Settings
from app.database import Database
from app.main import create_app

DOWNSTREAM = "http://downstream.test/events"


class FakeDownstream:
    """Scripted downstream. `responses` is consumed in order; the last entry repeats.
    An entry is an int status code or an Exception instance to raise."""

    def __init__(self, responses=(200,), delay: float = 0.0):
        self.responses = list(responses)
        self.delay = delay
        self.calls: list[dict] = []
        self.in_flight = 0
        self.max_in_flight = 0

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            self.calls.append({"json": __import__("json").loads(request.content), "headers": dict(request.headers)})
            outcome = self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]
            if isinstance(outcome, Exception):
                raise outcome
            return httpx.Response(outcome, json={"ok": outcome < 400})
        finally:
            self.in_flight -= 1


@asynccontextmanager
async def running_app(tmp_path, downstream: FakeDownstream, **overrides):
    settings = Settings(
        db_path=str(tmp_path / "test.db"),
        downstream_url=DOWNSTREAM,
        cpu_workers=1,
        delivery_workers=4,
        max_attempts=4,
        backoff_base=0.01,
        backoff_max=0.05,
        shutdown_grace=1.0,
    )
    for name, value in overrides.items():
        setattr(settings, name, value)
    app = create_app(settings, http_transport=httpx.MockTransport(downstream))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://ingest.test") as client:
            yield app, client


def payload(i: int = 1, content: str | None = None) -> dict:
    return {
        "event_id": f"evt_{i}",
        "tenant_id": "tenant_a",
        "content": content or f"user{i}@example.com SSN 123-45-6789 ticket {i}",
    }


async def post(client, body, key):
    return await client.post("/webhooks/ingest", json=body, headers={"X-Idempotency-Key": key})


async def wait_for_status(app, key, statuses=("delivered", "failed"), timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        row = await app.state.db.get_event(key)
        if row and row.status in statuses:
            return row
        await asyncio.sleep(0.02)
    raise AssertionError(f"{key} never reached {statuses}; last row: {row}")


async def count_rows(app) -> int:
    async with app.state.db.conn.execute("SELECT COUNT(*) FROM events") as cur:
        return (await cur.fetchone())[0]


# --- Idempotency ---------------------------------------------------------------

async def test_concurrent_duplicates_create_one_row_and_one_delivery(tmp_path):
    downstream = FakeDownstream()
    async with running_app(tmp_path, downstream) as (app, client):
        responses = await asyncio.gather(*(post(client, payload(1), "idem-1") for _ in range(20)))
        codes = sorted(r.status_code for r in responses)
        assert codes == [200] * 19 + [202], codes  # exactly one winner

        row = await wait_for_status(app, "idem-1")
        assert row.status == "delivered"
        assert await count_rows(app) == 1
        await asyncio.sleep(0.2)  # give any (wrong) extra delivery a chance to show up
        assert len(downstream.calls) == 1


async def test_retry_after_delivery_is_acknowledged_without_new_work(tmp_path):
    downstream = FakeDownstream()
    async with running_app(tmp_path, downstream) as (app, client):
        assert (await post(client, payload(1), "idem-1")).status_code == 202
        await wait_for_status(app, "idem-1")

        again = await post(client, payload(1), "idem-1")  # sender retries later
        assert again.status_code == 200
        assert again.json()["status"] == "duplicate"
        assert again.json()["event_status"] == "delivered"
        await asyncio.sleep(0.1)
        assert len(downstream.calls) == 1


async def test_same_key_different_payload_keeps_the_original(tmp_path):
    downstream = FakeDownstream()
    async with running_app(tmp_path, downstream) as (app, client):
        await post(client, payload(1, content="original"), "idem-1")
        resp = await post(client, payload(1, content="something else"), "idem-1")
        assert resp.status_code == 200
        row = await wait_for_status(app, "idem-1")
        assert row.cleaned_text == "original"
        assert len(downstream.calls) == 1


async def test_missing_or_blank_idempotency_key_is_rejected(tmp_path):
    async with running_app(tmp_path, FakeDownstream()) as (app, client):
        assert (await client.post("/webhooks/ingest", json=payload(1))).status_code == 400
        assert (await post(client, payload(1), "   ")).status_code == 400
        assert await count_rows(app) == 0


# --- Fast acknowledgement ------------------------------------------------------

async def test_ack_does_not_wait_for_slow_downstream(tmp_path):
    downstream = FakeDownstream(delay=1.0)
    async with running_app(tmp_path, downstream) as (app, client):
        t0 = time.perf_counter()
        resp = await post(client, payload(1), "idem-1")
        elapsed = time.perf_counter() - t0
        assert resp.status_code == 202
        assert elapsed < 0.3, f"ack took {elapsed:.3f}s; it must not wait for the downstream"
        row = await app.state.db.get_event("idem-1")
        assert row.status == "pending"  # persisted before the ack
        await wait_for_status(app, "idem-1")


async def test_pii_is_redacted_before_storage_and_delivery(tmp_path):
    downstream = FakeDownstream()
    async with running_app(tmp_path, downstream) as (app, client):
        await post(client, payload(1), "idem-1")
        row = await wait_for_status(app, "idem-1")
        for text in (row.cleaned_text, downstream.calls[0]["json"]["text"]):
            assert "123-45-6789" not in text and "@example.com" not in text
        assert row.fingerprint and len(row.fingerprint) == 64
        assert downstream.calls[0]["headers"]["idempotency-key"] == "idem-1"


# --- Downstream failures & retries --------------------------------------------

async def test_transient_503s_are_retried_until_delivered(tmp_path):
    downstream = FakeDownstream(responses=[503, 503, 200])
    async with running_app(tmp_path, downstream) as (app, client):
        await post(client, payload(1), "idem-1")
        row = await wait_for_status(app, "idem-1")
        assert row.status == "delivered"
        assert row.attempts == 3
        assert len(downstream.calls) == 3


async def test_connection_errors_and_timeouts_are_retried(tmp_path):
    req = httpx.Request("POST", DOWNSTREAM)
    downstream = FakeDownstream(
        responses=[httpx.ConnectError("refused", request=req), httpx.ReadTimeout("slow", request=req), 200]
    )
    async with running_app(tmp_path, downstream) as (app, client):
        await post(client, payload(1), "idem-1")
        row = await wait_for_status(app, "idem-1")
        assert row.status == "delivered"
        assert row.attempts == 3


async def test_non_retryable_4xx_fails_immediately(tmp_path):
    downstream = FakeDownstream(responses=[400])
    async with running_app(tmp_path, downstream) as (app, client):
        await post(client, payload(1), "idem-1")
        row = await wait_for_status(app, "idem-1")
        assert row.status == "failed"
        assert row.attempts == 1
        assert "400" in row.last_error


async def test_gives_up_after_max_attempts(tmp_path):
    downstream = FakeDownstream(responses=[503])
    async with running_app(tmp_path, downstream, max_attempts=3) as (app, client):
        await post(client, payload(1), "idem-1")
        row = await wait_for_status(app, "idem-1")
        assert row.status == "failed"
        assert row.attempts == 3
        assert len(downstream.calls) == 3

        status = await client.get("/webhooks/idem-1")
        assert status.json()["status"] == "failed"


async def test_downstream_concurrency_is_bounded(tmp_path):
    downstream = FakeDownstream(delay=0.05)
    async with running_app(tmp_path, downstream, delivery_workers=3) as (app, client):
        await asyncio.gather(*(post(client, payload(i), f"idem-{i}") for i in range(12)))
        for i in range(12):
            assert (await wait_for_status(app, f"idem-{i}")).status == "delivered"
        assert downstream.max_in_flight <= 3
        assert len(downstream.calls) == 12


# --- Durability ----------------------------------------------------------------

async def test_pending_events_are_recovered_on_startup(tmp_path):
    # Simulate a crash right after the ack: the row exists as 'pending', nothing in memory.
    db = Database(str(tmp_path / "test.db"))
    await db.connect()
    await db.insert_event("idem-crash", "evt_crash", "tenant_a", "already scrubbed text")
    await db.close()

    downstream = FakeDownstream()
    async with running_app(tmp_path, downstream) as (app, client):
        row = await wait_for_status(app, "idem-crash")
        assert row.status == "delivered"
        assert len(downstream.calls) == 1
