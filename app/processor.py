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
    """Redact PII. Fast enough to do inside the request."""
    cleaned = raw_text
    for pattern in PII_PATTERNS:
        cleaned = pattern.sub("[REDACTED]", cleaned)
    return cleaned


def fingerprint(cleaned_text: str, blob_iterations: int = DEFAULT_ITERATIONS) -> str:
    """Slow on purpose (~40-60ms of CPU). Runs in the process pool, not on the event loop."""
    digest = cleaned_text.encode("utf-8")
    for _ in range(blob_iterations):
        digest = hashlib.sha256(digest).digest()
    return digest.hex()


def lower_priority(niceness: int) -> None:
    """Pool initializer: lower the priority of the hashing processes so the server wins."""
    if niceness > 0:
        os.nice(niceness)


def scrub_and_fingerprint(raw_text: str, blob_iterations: int = DEFAULT_ITERATIONS) -> tuple[str, str]:
    """Old combined helper, kept so nothing that used it breaks."""
    cleaned = scrub(raw_text)
    return cleaned, fingerprint(cleaned, blob_iterations)
