"""Retry dengan exponential backoff + jitter, dan pembatas laju (rate limiter)."""
from __future__ import annotations

import functools
import logging
import random
import time
from collections.abc import Callable

log = logging.getLogger(__name__)


class RateLimiter:
    """Menjamin jarak minimal `min_interval` detik antar pemanggilan."""

    def __init__(self, min_interval: float, clock=time.monotonic, sleep=time.sleep):
        self.min_interval = min_interval
        self._clock = clock
        self._sleep = sleep
        self._last: float | None = None

    def wait(self) -> None:
        now = self._clock()
        if self._last is not None:
            remaining = self.min_interval - (now - self._last)
            if remaining > 0:
                self._sleep(remaining)
        self._last = self._clock()


def retry(
    max_attempts: int = 4,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    sleep: Callable[[float], None] = time.sleep,
    jitter: bool = True,
):
    """Dekorator: ulangi fungsi bila melempar `retry_on`, jeda 2^n * base_delay (maks max_delay)."""

    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(1, max_attempts + 1):
                try:
                    return func(*args, **kwargs)
                except retry_on as exc:
                    if attempt == max_attempts:
                        log.error("%s gagal setelah %d percobaan: %s", func.__name__, attempt, exc)
                        raise
                    delay = min(max_delay, base_delay * (2 ** (attempt - 1)))
                    if jitter:
                        delay *= random.uniform(0.5, 1.0)
                    log.warning(
                        "%s percobaan %d/%d gagal (%s). Ulangi dalam %.2f detik.",
                        func.__name__, attempt, max_attempts, exc, delay,
                    )
                    sleep(delay)

        return wrapper

    return decorator
