import hashlib
import os
import re

PII_PATTERNS = [
    re.compile(r"\b\d{3}-\d{2}-\d{4}\b"),
    re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b"),
    re.compile(r"\b(?:\d[ -]*?){13,16}\b"),
]

DEFAULT_ITERATIONS = 120_000


def scrub(raw_text: str) -> str:
    """Redact common PII patterns. Cheap (microseconds), safe to run in the request path."""
    cleaned = raw_text
    for pattern in PII_PATTERNS:
        cleaned = pattern.sub("[REDACTED]", cleaned)
    return cleaned


def fingerprint(cleaned_text: str, blob_iterations: int = DEFAULT_ITERATIONS) -> str:
    """
    Deterministic cryptographic fingerprint of already-scrubbed text.
    CPU-bound (~40-60ms per invocation) and holds the GIL (hashlib only releases it
    for inputs > 2 KB), so it must run in a separate process, never on the event loop.
    Top-level function so it can be pickled for ProcessPoolExecutor.
    """
    digest = cleaned_text.encode("utf-8")
    for _ in range(blob_iterations):
        digest = hashlib.sha256(digest).digest()
    return digest.hex()


def lower_priority(niceness: int) -> None:
    """ProcessPoolExecutor initializer: run CPU-bound workers at lower OS priority so the
    latency-sensitive event loop (and anything else on the box) wins when cores are busy."""
    if niceness > 0:
        os.nice(niceness)


def scrub_and_fingerprint(raw_text: str, blob_iterations: int = DEFAULT_ITERATIONS) -> tuple[str, str]:
    """Original combined API, kept for compatibility. Same output as before."""
    cleaned = scrub(raw_text)
    return cleaned, fingerprint(cleaned, blob_iterations)
