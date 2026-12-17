import asyncio
import gc
import logging
from concurrent.futures import ProcessPoolExecutor
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel

from app.config import Settings
from app.database import Database
from app.processor import fingerprint, lower_priority, scrub
from app.worker import DeliveryService

logger = logging.getLogger("app")


class WebhookPayload(BaseModel):
    event_id: str
    tenant_id: str
    content: str


def create_app(settings: Settings | None = None, http_transport: httpx.AsyncBaseTransport | None = None) -> FastAPI:
    """App factory. Tests pass their own settings and a fake HTTP transport for the downstream."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        cfg = settings or Settings.from_env()
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)  # one line per request is noise; we log outcomes ourselves
        logging.getLogger("httpx").setLevel(logging.WARNING)  # one line per request is noise; we log outcomes ourselves

        db = Database(cfg.db_path)
        await db.connect()

        cpu_pool = ProcessPoolExecutor(
            max_workers=cfg.cpu_workers, initializer=lower_priority, initargs=(cfg.cpu_niceness,)
        )
        # Warm the pool now: spawning worker processes is slow (~100s of ms) and
        # must not happen during the first burst of traffic.
        loop = asyncio.get_running_loop()
        await asyncio.gather(*(loop.run_in_executor(cpu_pool, fingerprint, "warmup", 1) for _ in range(cfg.cpu_workers)))

        http = httpx.AsyncClient(
            transport=http_transport,
            timeout=httpx.Timeout(cfg.request_timeout, connect=cfg.connect_timeout),
            limits=httpx.Limits(max_connections=cfg.delivery_workers),
        )
        service = DeliveryService(db, cfg, http, cpu_pool)
        await service.start()

        app.state.db = db
        app.state.service = service

        # Move everything allocated during startup (FastAPI, pydantic, httpx internals...)
        # out of the garbage collector's view. Otherwise a full GC pass during a traffic
        # burst walks all of it and can pause the event loop for tens of milliseconds.
        gc.collect()
        gc.freeze()
        logger.info("started: cpu_workers=%d delivery_workers=%d db=%s", cfg.cpu_workers, cfg.delivery_workers, cfg.db_path)
        try:
            yield
        finally:
            logger.info("shutting down")
            await service.stop()
            await http.aclose()
            cpu_pool.shutdown(wait=True, cancel_futures=True)
            await db.close()

    app = FastAPI(title="Webhook Ingestion Service", lifespan=lifespan)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.post("/webhooks/ingest", status_code=202)
    async def ingest_webhook(
        payload: WebhookPayload,
        request: Request,
        response: Response,
        x_idempotency_key: str | None = Header(default=None),
    ):
        key = (x_idempotency_key or "").strip()
        if not key:
            raise HTTPException(status_code=400, detail="Missing X-Idempotency-Key header")

        # Only cheap work here: regex redaction + one SQLite insert. The row is committed
        # before we answer, so an acknowledged webhook is never only in memory.
        cleaned_text = scrub(payload.content)
        db: Database = request.app.state.db
        created, row = await db.insert_event(key, payload.event_id, payload.tenant_id, cleaned_text)

        if created:
            request.app.state.service.enqueue(row)
            return {"status": "accepted", "idempotency_key": key}

        # Duplicate delivery (sender retry). Safe to acknowledge again; do no new work.
        if (row.event_id, row.tenant_id, row.cleaned_text) != (payload.event_id, payload.tenant_id, cleaned_text):
            logger.warning("idempotency key %s reused with a different payload; ignoring the new payload", key)
        response.status_code = 200
        return {"status": "duplicate", "idempotency_key": key, "event_status": row.status}

    @app.get("/webhooks/{idempotency_key}")
    async def get_webhook_status(idempotency_key: str, request: Request):
        row = await request.app.state.db.get_event(idempotency_key)
        if row is None:
            raise HTTPException(status_code=404, detail="Unknown idempotency key")
        return {
            "idempotency_key": row.idempotency_key,
            "event_id": row.event_id,
            "status": row.status,
            "attempts": row.attempts,
            "last_error": row.last_error,
        }

    return app


app = create_app()
