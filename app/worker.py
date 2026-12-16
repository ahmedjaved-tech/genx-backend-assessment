"""
Background processing: fingerprint (CPU, in a process pool) -> deliver (I/O, with retries).

Flow per event:
    request handler -> DB row (status=pending) -> queue.put(key) -> 202
    worker: load row -> fingerprint in process pool -> save -> deliver with retry
            -> mark delivered (or failed after permanent error / attempts exhausted)

The asyncio.Queue is only a fast in-memory hand-off of rows that are already committed
to SQLite; the database is the source of truth. So if the process dies, nothing
acknowledged is lost: on startup every row still 'pending' is put back on the queue.
Each row is enqueued exactly once per process (by the request that inserted it, or by
startup recovery, which runs before requests are served).

A fixed number of worker tasks consume the queue, which also bounds how many
downstream requests are in flight at once (= delivery_workers).
"""

import asyncio
import logging
from concurrent.futures import ProcessPoolExecutor

import httpx

from app.config import Settings
from app.database import Database, EventRow
from app.downstream import DeliveryError, deliver_with_retry
from app.processor import fingerprint

logger = logging.getLogger("app.worker")


class DeliveryService:
    def __init__(self, db: Database, settings: Settings, http_client: httpx.AsyncClient, cpu_pool: ProcessPoolExecutor):
        self.db = db
        self.settings = settings
        self.http = http_client
        self.cpu_pool = cpu_pool
        self.queue: asyncio.Queue[EventRow] = asyncio.Queue()
        self._workers: list[asyncio.Task] = []

    async def start(self) -> None:
        for i in range(self.settings.delivery_workers):
            self._workers.append(asyncio.create_task(self._run(i), name=f"delivery-worker-{i}"))
        recovered = await self.db.pending_events()
        for row in recovered:
            self.enqueue(row)
        if recovered:
            logger.info("recovered %d pending event(s) from a previous run", len(recovered))

    def enqueue(self, row: EventRow) -> None:
        self.queue.put_nowait(row)

    async def stop(self) -> None:
        """Let queued work drain for up to shutdown_grace seconds, then cancel.
        Anything not finished stays 'pending' in SQLite and is retried on next startup."""
        try:
            await asyncio.wait_for(self.queue.join(), timeout=self.settings.shutdown_grace)
        except asyncio.TimeoutError:
            logger.warning("shutdown: %d event(s) not finished; they stay pending for next start", self.queue.qsize())
        for task in self._workers:
            task.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()

    async def _run(self, worker_id: int) -> None:
        while True:
            row = await self.queue.get()
            try:
                await self.process(row)
            except asyncio.CancelledError:
                raise
            except Exception:
                # Unexpected bug / DB error: log it, leave the row pending so a restart retries it.
                logger.exception("worker %d: unexpected error processing key=%s", worker_id, row.idempotency_key)
            finally:
                self.queue.task_done()

    async def process(self, row: EventRow) -> None:
        key = row.idempotency_key
        if row.status != "pending":
            return  # already handled -- never deliver twice

        fp = row.fingerprint
        if fp is None:
            loop = asyncio.get_running_loop()
            fp = await loop.run_in_executor(self.cpu_pool, fingerprint, row.cleaned_text)
            await self.db.set_fingerprint(key, fp)

        payload = {"event_id": row.event_id, "text": row.cleaned_text, "fingerprint": fp}

        async def record(error: str | None) -> None:
            await self.db.record_attempt(key, error)

        try:
            attempts = await deliver_with_retry(
                self.http,
                self.settings.downstream_url,
                payload,
                key,
                max_attempts=self.settings.max_attempts,
                backoff_base=self.settings.backoff_base,
                backoff_max=self.settings.backoff_max,
                on_attempt=record,
            )
        except DeliveryError as exc:
            await self.db.mark_failed(key, str(exc))
            logger.error("event %s (key=%s) FAILED permanently: %s", row.event_id, key, exc)
            return

        await self.db.mark_delivered(key)
        logger.info("event %s (key=%s) delivered after %d attempt(s)", row.event_id, key, attempts)
