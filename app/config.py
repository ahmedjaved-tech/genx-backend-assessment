import os
from dataclasses import dataclass, field


def _default_cpu_workers() -> int:
    # Leave one core for the event loop / uvicorn; cap at 4 so a big box doesn't spawn dozens.
    return max(1, min(4, (os.cpu_count() or 2) - 1))


@dataclass
class Settings:
    """All tunables in one place. Every field can be overridden with an env var (see from_env)."""

    db_path: str = "webhooks.db"
    downstream_url: str = "http://127.0.0.1:9001/events"

    # Concurrency
    delivery_workers: int = 10  # also the max number of in-flight downstream requests
    cpu_workers: int = field(default_factory=_default_cpu_workers)
    cpu_niceness: int = 10  # CPU pool runs at lower OS priority than the event loop

    # Downstream HTTP
    request_timeout: float = 10.0  # total per attempt; must be well above downstream latency
    connect_timeout: float = 2.0

    # Retries: exponential backoff with full jitter
    max_attempts: int = 10
    backoff_base: float = 0.2
    backoff_max: float = 30.0

    # Graceful shutdown: how long to let queued work drain before cancelling
    shutdown_grace: float = 3.0

    @classmethod
    def from_env(cls) -> "Settings":
        s = cls()
        env = os.environ
        s.db_path = env.get("WEBHOOK_DB_PATH", s.db_path)
        s.downstream_url = env.get("DOWNSTREAM_URL", s.downstream_url)
        s.delivery_workers = int(env.get("DELIVERY_WORKERS", s.delivery_workers))
        s.cpu_workers = int(env.get("CPU_WORKERS", s.cpu_workers))
        s.cpu_niceness = int(env.get("CPU_NICENESS", s.cpu_niceness))
        s.request_timeout = float(env.get("DOWNSTREAM_TIMEOUT", s.request_timeout))
        s.max_attempts = int(env.get("DELIVERY_MAX_ATTEMPTS", s.max_attempts))
        s.backoff_base = float(env.get("BACKOFF_BASE", s.backoff_base))
        s.backoff_max = float(env.get("BACKOFF_MAX", s.backoff_max))
        s.shutdown_grace = float(env.get("SHUTDOWN_GRACE", s.shutdown_grace))
        return s
