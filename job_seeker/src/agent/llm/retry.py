from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import TypeVar

import httpx

T = TypeVar("T")


def _status_code(exc: Exception) -> int | None:
    """HTTP status of an LLM client error: httpx (Mistral) or openai SDK (OpenRouter)."""
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code
    status = getattr(exc, "status_code", None)
    return status if isinstance(status, int) else None


async def ainvoke_with_retry(
    invoke_fn: Callable[[], Awaitable[T]],
    *,
    logger,
    operation_name: str,
    max_retries: int = 4,
    base_delay: float = 2.0,
    max_delay: float = 30.0,
    jitter: float = 0.5,
    retry_status_codes: tuple[int, ...] = (429,),
) -> T:
    """Invoke an async LLM call with exponential backoff on transient HTTP errors."""
    delay = base_delay
    for attempt in range(1, max_retries + 1):
        try:
            return await invoke_fn()
        except Exception as exc:
            status_code = _status_code(exc)
            if status_code is None:
                raise
            should_retry = status_code in retry_status_codes and attempt < max_retries
            if not should_retry:
                raise

            wait = min(delay + random.uniform(-jitter, jitter), max_delay)
            logger.warning(
                "%s: rate-limited/status=%d (attempt %d/%d), retrying in %.1fs",
                operation_name,
                status_code,
                attempt,
                max_retries,
                wait,
            )
            await asyncio.sleep(wait)
            delay *= 2

    raise RuntimeError(f"{operation_name}: exhausted retries")
