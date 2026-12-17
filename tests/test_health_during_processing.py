"""
The burst test only checks /health while the 60 POSTs are in flight, and that's over
in under 100ms now. Most of the heavy work happens after the acks, so this test keeps
checking /health until every event has been delivered.
"""

import asyncio
import time

import httpx

from test_burst_load import DOWNSTREAM_URL, INGEST_URL, running_services  # noqa: F401  (fixture)


async def test_health_stays_fast_while_background_work_runs(running_services):
    unique_count = 30
    latencies_ms: list[float] = []
    done = asyncio.Event()

    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.post(f"{DOWNSTREAM_URL}/reset")

        async def probe():
            while not done.is_set():
                t0 = time.perf_counter()
                resp = await client.get(f"{INGEST_URL}/health")
                latencies_ms.append((time.perf_counter() - t0) * 1000)
                assert resp.status_code == 200
                await asyncio.sleep(0.01)

        probe_task = asyncio.create_task(probe())
        try:
            responses = await asyncio.gather(*(
                client.post(
                    f"{INGEST_URL}/webhooks/ingest",
                    json={"event_id": f"evt_{i}", "tenant_id": "t", "content": f"user{i}@example.com"},
                    headers={"X-Idempotency-Key": f"k_{i}"},
                )
                for i in range(unique_count)
            ))
            assert all(r.status_code == 202 for r in responses)

            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                stats = (await client.get(f"{DOWNSTREAM_URL}/stats")).json()
                if stats["unique_events"] == unique_count:
                    break
                await asyncio.sleep(0.1)
        finally:
            done.set()
            await probe_task

    assert stats["unique_events"] == unique_count
    assert stats["total_accepted"] == unique_count
    assert len(latencies_ms) >= 20, f"only {len(latencies_ms)} probes ran; test did not exercise the processing window"
    # On my laptop a single probe would sometimes spike to ~150ms, even with no hashing
    # running, so check p95 plus a loose max. The old code stalled for ~2.4s, so this
    # still catches a blocked event loop.
    ordered = sorted(latencies_ms)
    p95 = ordered[int(len(ordered) * 0.95) - 1]
    assert p95 < 50.0, f"p95 /health {p95:.1f}ms over {len(ordered)} probes"
    assert ordered[-1] < 250.0, f"max /health {ordered[-1]:.1f}ms over {len(ordered)} probes"
