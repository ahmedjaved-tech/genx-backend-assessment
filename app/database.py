"""
SQLite persistence.

Design:
- ONE long-lived aiosqlite connection per process. aiosqlite runs every statement on a
  single background thread, in order, so writes from many coroutines are serialized
  without "database is locked" errors and without opening a connection per call.
- Autocommit mode (isolation_level=None): every statement is its own transaction, so a
  row is durable as soon as `await insert_event(...)` returns -- before we send the 202.
- WAL journal + synchronous=NORMAL: fast commits, readers don't block the writer.
- UNIQUE(idempotency_key) + INSERT ... ON CONFLICT DO NOTHING: the database itself decides
  which of two simultaneous duplicates "wins". No check-then-insert race is possible.
"""

from dataclasses import dataclass

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    idempotency_key TEXT NOT NULL UNIQUE,
    event_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    cleaned_text TEXT NOT NULL,
    fingerprint TEXT,
    status TEXT NOT NULL DEFAULT 'pending',  -- pending | delivered | failed
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_events_status ON events(status);
"""


@dataclass
class EventRow:
    idempotency_key: str
    event_id: str
    tenant_id: str
    cleaned_text: str
    fingerprint: str | None
    status: str
    attempts: int
    last_error: str | None


_COLUMNS = "idempotency_key, event_id, tenant_id, cleaned_text, fingerprint, status, attempts, last_error"


class Database:
    def __init__(self, path: str):
        self.path = path
        self._conn: aiosqlite.Connection | None = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not connected")
        return self._conn

    async def connect(self) -> None:
        self._conn = await aiosqlite.connect(self.path, isolation_level=None)
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA synchronous=NORMAL")
        await self._conn.execute("PRAGMA busy_timeout=5000")
        await self._conn.executescript(SCHEMA)

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def insert_event(
        self, idempotency_key: str, event_id: str, tenant_id: str, cleaned_text: str
    ) -> tuple[bool, EventRow]:
        """Insert if the key is new. Returns (created, row). Atomic under concurrency.

        RETURNING gives back the row only when this call inserted it, so the common
        (new event) path is a single round trip; duplicates need one extra SELECT.
        """
        async with self.conn.execute(
            f"""
            INSERT INTO events (idempotency_key, event_id, tenant_id, cleaned_text)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(idempotency_key) DO NOTHING
            RETURNING {_COLUMNS}
            """,
            (idempotency_key, event_id, tenant_id, cleaned_text),
        ) as cur:
            inserted = await cur.fetchone()
        if inserted is not None:
            return True, EventRow(*inserted)
        existing = await self.get_event(idempotency_key)
        assert existing is not None  # conflict means the row exists
        return False, existing

    async def get_event(self, idempotency_key: str) -> EventRow | None:
        async with self.conn.execute(
            f"SELECT {_COLUMNS} FROM events WHERE idempotency_key = ?", (idempotency_key,)
        ) as cur:
            r = await cur.fetchone()
        return EventRow(*r) if r else None

    async def pending_events(self) -> list[EventRow]:
        """Rows accepted but not yet delivered -- used to recover work after a restart."""
        async with self.conn.execute(
            f"SELECT {_COLUMNS} FROM events WHERE status = 'pending' ORDER BY id"
        ) as cur:
            return [EventRow(*r) for r in await cur.fetchall()]

    async def set_fingerprint(self, idempotency_key: str, fingerprint: str) -> None:
        await self.conn.execute(
            "UPDATE events SET fingerprint = ?, updated_at = CURRENT_TIMESTAMP WHERE idempotency_key = ?",
            (fingerprint, idempotency_key),
        )

    async def record_attempt(self, idempotency_key: str, error: str | None) -> None:
        await self.conn.execute(
            """UPDATE events SET attempts = attempts + 1, last_error = ?, updated_at = CURRENT_TIMESTAMP
               WHERE idempotency_key = ?""",
            (error, idempotency_key),
        )

    async def mark_delivered(self, idempotency_key: str) -> None:
        await self.conn.execute(
            """UPDATE events SET status = 'delivered', last_error = NULL, updated_at = CURRENT_TIMESTAMP
               WHERE idempotency_key = ?""",
            (idempotency_key,),
        )

    async def mark_failed(self, idempotency_key: str, error: str) -> None:
        await self.conn.execute(
            """UPDATE events SET status = 'failed', last_error = ?, updated_at = CURRENT_TIMESTAMP
               WHERE idempotency_key = ?""",
            (error, idempotency_key),
        )
