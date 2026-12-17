"""
Sends events to the downstream service and retries the ones that fail.

Retries 5xx, 429, timeouts and connection errors. Other 4xx won't get better on retry.
Backoff is exponential with full jitter so failed events don't all retry at once.
"""

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable

import httpx

logger = logging.getLogger("app.downstream")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class DeliveryError(Exception):
    def __init__(self, message: str, retryable: bool):
        super().__init__(message)
        self.retryable = retryable


def backoff_delay(attempt: int, base: float, cap: float) -> float:
    """Full-jitter delay before retry number `attempt` (1 = first retry)."""
    return random.uniform(0, min(cap, base * (2 ** (attempt - 1))))


async def post_once(client: httpx.AsyncClient, url: str, payload: dict, idempotency_key: str) -> None:
    """One delivery attempt. Raises DeliveryError (retryable or not) on failure."""
    try:
        response = await client.post(url, json=payload, headers={"Idempotency-Key": idempotency_key})
    except httpx.TimeoutException as exc:
        raise DeliveryError(f"timeout: {exc!r}", retryable=True) from exc
    except httpx.TransportError as exc:  # connection refused/reset, DNS, etc.
        raise DeliveryError(f"transport error: {exc!r}", retryable=True) from exc

    if response.is_success:
        return
    retryable = response.status_code in RETRYABLE_STATUS
    raise DeliveryError(f"HTTP {response.status_code}", retryable=retryable)


async def deliver_with_retry(
    client: httpx.AsyncClient,
    url: str,
    payload: dict,
    idempotency_key: str,
    *,
    max_attempts: int,
    backoff_base: float,
    backoff_max: float,
    on_attempt: Callable[[str | None], Awaitable[None]] | None = None,
) -> int:
    """
    Deliver with retries. Returns the number of attempts used on success.
    Raises the last DeliveryError once the error is permanent or attempts run out.
    `on_attempt(error_or_None)` is awaited after every attempt (used to record attempts in the DB).
    """
    for attempt in range(1, max_attempts + 1):
        try:
            await post_once(client, url, payload, idempotency_key)
        except DeliveryError as exc:
            if on_attempt:
                await on_attempt(str(exc))
            if not exc.retryable or attempt == max_attempts:
                raise
            delay = backoff_delay(attempt, backoff_base, backoff_max)
            logger.warning(
                "delivery attempt %d/%d failed for key=%s (%s); retrying in %.2fs",
                attempt, max_attempts, idempotency_key, exc, delay,
            )
            await asyncio.sleep(delay)
        else:
            if on_attempt:
                await on_attempt(None)
            return attempt
    raise AssertionError("unreachable")
