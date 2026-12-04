import math

import pytest

from commerce_intelligence.producer.rate import RateLimiter


class Clock:
    def __init__(self):
        self.now = 0.0

    def read(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


@pytest.mark.parametrize("rate", [10, 100, 500])
def test_pacing(rate):
    clock = Clock()
    limiter = RateLimiter(rate, clock.read, clock.sleep)
    for i in range(20):
        limiter.wait()
        assert clock.now == pytest.approx(i / rate)


def test_no_catchup_after_stall():
    clock = Clock()
    limiter = RateLimiter(100, clock.read, clock.sleep)
    limiter.wait()
    clock.now = 1.0
    limiter.wait()
    limiter.wait()
    assert clock.now == pytest.approx(1.01)


@pytest.mark.parametrize("rate", [0, -1, math.nan, math.inf])
def test_reject_invalid_rate(rate):
    with pytest.raises(ValueError, match="positive and finite"):
        RateLimiter(rate)


def test_short_scheduler_jitter_does_not_accumulate():
    clock = Clock()

    def oversleep(seconds):
        clock.now += seconds + 0.003

    limiter = RateLimiter(500, clock.read, oversleep)
    for _ in range(500):
        limiter.wait()
    assert 0.998 <= clock.now <= 1.003
