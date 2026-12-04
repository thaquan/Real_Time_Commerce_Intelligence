"""Monotonic pacing for bounded Kafka publishing."""

import math
import time
from collections.abc import Callable


class RateLimiter:
    """Pace records with bounded catch-up for scheduler jitter."""

    def __init__(
        self,
        rate: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if not math.isfinite(rate) or rate <= 0:
            raise ValueError("rate must be positive and finite")
        self.interval = 1 / rate
        self.max_lateness = max(self.interval, 0.02)
        self.clock = clock
        self.sleep = sleep
        self.next_at: float | None = None

    def wait(self) -> None:
        """Wait for the next slot; permit brief jitter but discard prolonged backlog."""
        now = self.clock()
        due = now if self.next_at is None else self.next_at
        while now < due:
            self.sleep(due - now)
            now = self.clock()
        if now - due >= self.max_lateness:
            due = now
        self.next_at = due + self.interval
